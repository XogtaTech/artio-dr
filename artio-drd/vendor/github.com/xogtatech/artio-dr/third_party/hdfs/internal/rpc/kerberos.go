package rpc

import (
	"errors"
	"fmt"
	"net"
	"regexp"
	"sort"
	"strings"

	hadoop "github.com/xogtatech/artio-dr/third_party/hdfs/internal/protocol/hadoop_common"
	"github.com/xogtatech/artio-dr/third_party/hdfs/internal/sasl"
	"github.com/jcmturner/gokrb5/v8/gssapi"
	"github.com/jcmturner/gokrb5/v8/iana/keyusage"
	"github.com/jcmturner/gokrb5/v8/spnego"
	krbtypes "github.com/jcmturner/gokrb5/v8/types"
)

const saslRpcCallId = -33

var (
	errKerberosNotSupported = errors.New("kerberos authentication not supported by namenode")
	krbSPNHost              = regexp.MustCompile(`\A[^/]+/(_HOST)([@/]|\z)`)
)

// SASL security layers, RFC 4752 section 3.1. These are the values that
// hadoop.rpc.protection selects between: authentication, integrity, privacy.
const (
	saslLayerNone      byte = 0x01
	saslLayerIntegrity byte = 0x02
	saslLayerConf      byte = 0x04
)

func (c *NamenodeConnection) doKerberosHandshake() error {
	// Start negotiation, and get the list of supported mechanisms in reply.
	err := c.writeSaslRequest(&hadoop.RpcSaslProto{
		State: hadoop.RpcSaslProto_NEGOTIATE.Enum(),
	})
	if err != nil {
		return err
	}

	resp, err := c.readSaslResponse(hadoop.RpcSaslProto_NEGOTIATE)
	if err != nil {
		return err
	}

	var krbAuth, tokenAuth *hadoop.RpcSaslProto_SaslAuth
	for _, m := range resp.GetAuths() {
		switch m.GetMethod() {
		case "KERBEROS":
			krbAuth = m
		case "TOKEN":
			tokenAuth = m
		default:
		}
	}

	if krbAuth == nil {
		return errKerberosNotSupported
	}

	// Get a ticket from Kerberos, and send the initial token to the namenode.
	token, sessionKey, err := c.getKerberosTicket()
	if err != nil {
		return err
	}

	if tokenAuth != nil {
		challenge, err := sasl.ParseChallenge(tokenAuth.Challenge)
		if err != nil {
			return err
		}

		// Some versions of HDP 3.x expect us to pick the highest Qop, and
		// return a malformed response otherwise.
		sort.Sort(challenge.Qop)
		qop := challenge.Qop[0]

		switch qop {
		case sasl.QopPrivacy, sasl.QopIntegrity:
			// Switch to SASL RPC handler
			c.transport = &saslTransport{
				basicTransport: basicTransport{
					clientID: c.ClientID,
				},
				sessionKey: sessionKey,
				privacy:    qop == sasl.QopPrivacy,
			}
		case sasl.QopAuthentication:
			// No special transport is required.
		default:
			return errors.New("unexpected QOP in challenge")
		}
	}

	err = c.writeSaslRequest(&hadoop.RpcSaslProto{
		State: hadoop.RpcSaslProto_INITIATE.Enum(),
		Token: token.MechTokenBytes,
		Auths: []*hadoop.RpcSaslProto_SaslAuth{krbAuth},
	})
	if err != nil {
		return err
	}

	// In response, we get a server token to verify.
	resp, err = c.readSaslResponse(hadoop.RpcSaslProto_CHALLENGE)
	if err != nil {
		return err
	}

	var nnToken gssapi.WrapToken
	err = nnToken.Unmarshal(resp.GetToken(), true)
	if err != nil {
		return err
	}

	ok, err := nnToken.Verify(sessionKey, keyusage.GSSAPI_ACCEPTOR_SEAL)
	if err != nil {
		return fmt.Errorf("invalid server token: %w", err)
	}
	if !ok {
		return errors.New("invalid server token: verification failed")
	}

	// Choose a security layer and sign the choice back to the namenode.
	//
	// Upstream (v2.4.0 through v2.12.0) echoes the server's token payload
	// verbatim here, with a TODO acknowledging it. Echoing is not a selection:
	// RFC 4752 section 3.1 makes byte 0 of the acceptor's token a BITMASK of
	// layers the server accepts, and the initiator must answer with exactly
	// one of them. Echoing happens to be correct only when the server offers
	// auth alone, which is why hadoop.rpc.protection=authentication works and
	// nothing else does. The QOP chosen above from a TOKEN challenge, when the
	// namenode offers one, is overridden by what the Kerberos layer actually
	// offers. See PATCHES.md.
	if len(nnToken.Payload) < 4 {
		return fmt.Errorf("namenode security layer token is %d bytes, want 4",
			len(nnToken.Payload))
	}
	offered := nnToken.Payload[0]

	choice := make([]byte, 4)
	copy(choice, nnToken.Payload) // keep the server's max-buffer hint
	switch {
	case offered&saslLayerConf != 0:
		choice[0] = saslLayerConf
		c.transport = &saslTransport{
			basicTransport: basicTransport{clientID: c.ClientID},
			sessionKey:     sessionKey,
			privacy:        true,
		}
	case offered&saslLayerIntegrity != 0:
		choice[0] = saslLayerIntegrity
		c.transport = &saslTransport{
			basicTransport: basicTransport{clientID: c.ClientID},
			sessionKey:     sessionKey,
			privacy:        false,
		}
	case offered&saslLayerNone != 0:
		choice[0] = saslLayerNone
		c.transport = &basicTransport{clientID: c.ClientID}
	default:
		return fmt.Errorf("namenode offers no security layer this client "+
			"supports (mask 0x%02x)", offered)
	}

	signed, err := gssapi.NewInitiatorWrapToken(choice, sessionKey)
	if err != nil {
		return err
	}

	signedBytes, err := signed.Marshal()
	if err != nil {
		return err
	}

	err = c.writeSaslRequest(&hadoop.RpcSaslProto{
		State: hadoop.RpcSaslProto_RESPONSE.Enum(),
		Token: signedBytes,
	})
	if err != nil {
		return err
	}

	// Read the final response. If it's a SUCCESS, then we're done here.
	_, err = c.readSaslResponse(hadoop.RpcSaslProto_SUCCESS)
	return err
}

func (c *NamenodeConnection) writeSaslRequest(req *hadoop.RpcSaslProto) error {
	rrh := newRPCRequestHeader(saslRpcCallId, c.ClientID)
	packet, err := makeRPCPacket(rrh, req)
	if err != nil {
		return err
	}

	_, err = c.conn.Write(packet)
	return err
}

func (c *NamenodeConnection) readSaslMessage() (*hadoop.RpcSaslProto, error) {
	rrh := &hadoop.RpcResponseHeaderProto{}
	resp := &hadoop.RpcSaslProto{}
	err := readRPCPacket(c.connReader(), rrh, resp)
	if err != nil {
		return nil, err
	} else if int32(rrh.GetCallId()) != saslRpcCallId {
		return nil, errors.New("unexpected sequence number")
	} else if rrh.GetStatus() != hadoop.RpcResponseHeaderProto_SUCCESS {
		return nil, &NamenodeError{
			method:    "sasl",
			message:   rrh.GetErrorMsg(),
			code:      int(rrh.GetErrorDetail()),
			exception: rrh.GetExceptionClassName(),
		}
	}

	return resp, nil
}

func (c *NamenodeConnection) readSaslResponse(expectedState hadoop.RpcSaslProto_SaslState) (*hadoop.RpcSaslProto, error) {
	resp, err := c.readSaslMessage()
	if err != nil {
		return nil, err
	} else if resp.GetState() != expectedState {
		return nil, fmt.Errorf("unexpected SASL state: %s", resp.GetState().String())
	}

	return resp, nil
}

// hostResolver abstracts the DNS lookups used to resolve an SPN host, so the
// resolution logic can be tested without depending on real DNS.
type hostResolver interface {
	LookupAddr(addr string) ([]string, error)
	LookupHost(host string) ([]string, error)
}

type netHostResolver struct{}

func (netHostResolver) LookupAddr(addr string) ([]string, error) { return net.LookupAddr(addr) }
func (netHostResolver) LookupHost(host string) ([]string, error) { return net.LookupHost(host) }

var defaultHostResolver hostResolver = netHostResolver{}

// resolveSPNHost mirrors Hadoop's SecurityUtil.getServerPrincipal(String,
// InetAddress): when the namenode is configured by IP, the SPN host is the
// reverse-resolved name. An explicitly configured hostname is trusted as-is,
// since replacing it with a PTR name that differs from the principal in the
// KDC would break an otherwise working connection.
func resolveSPNHost(host string, resolver hostResolver) string {
	if net.ParseIP(host) == nil {
		return host
	}

	names, err := resolver.LookupAddr(host)
	if err != nil {
		return host
	}
	for _, name := range names {
		name = strings.TrimSuffix(name, ".")
		if forwardConfirms(name, host, resolver) {
			return name
		}
	}
	return host
}

// forwardConfirms implements forward-confirmed reverse DNS: a PTR name is
// only accepted if it resolves back to the original IP. A hostname may have
// several addresses (for example both A and AAAA records), so a single match
// is sufficient.
func forwardConfirms(name, addr string, resolver hostResolver) bool {
	ip := net.ParseIP(addr)
	if ip == nil {
		return false
	}

	addrs, err := resolver.LookupHost(name)
	if err != nil {
		return false
	}
	for _, a := range addrs {
		if resolved := net.ParseIP(a); resolved != nil && resolved.Equal(ip) {
			return true
		}
	}
	return false
}

// spnHost returns the host to substitute into the SPN. DNS resolution is
// skipped entirely when the configured SPN does not use the '_HOST' wildcard.
func (c *NamenodeConnection) spnHost() string {
	host, _, err := net.SplitHostPort(c.host.address)
	if err != nil {
		host = c.host.address
	}
	if strings.Contains(c.kerberosServicePrincipleName, "_HOST") {
		return resolveSPNHost(host, defaultHostResolver)
	}
	return host
}

// getKerberosTicket returns an initial kerberos negotiation token and the
// paired session key, along with an error if any occured.
func (c *NamenodeConnection) getKerberosTicket() (spnego.NegTokenInit, krbtypes.EncryptionKey, error) {
	spn := replaceSPNHostWildcard(c.kerberosServicePrincipleName, c.spnHost())

	ticket, key, err := c.kerberosClient.GetServiceTicket(spn)
	if err != nil {
		return spnego.NegTokenInit{}, key, err
	}

	token, err := spnego.NewNegTokenInitKRB5(c.kerberosClient, ticket, key)
	return token, key, err
}

// replaceSPNHostWildcard substitutes the special string '_HOST' in the given
// SPN for the given (current) host.
func replaceSPNHostWildcard(spn, host string) string {
	res := krbSPNHost.FindStringSubmatchIndex(spn)
	if res == nil || res[2] == -1 {
		return spn
	}

	return spn[:res[2]] + host + spn[res[3]:]
}
