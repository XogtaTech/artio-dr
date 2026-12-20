// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.

package com.xogtatech.artio.acceptance;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;

/**
 * Hex-dumping TCP proxy for SASL wire comparison: forwards listenPort to
 * targetPort and prints the first bytes of each direction, so the handshake
 * the working Java client speaks can be diffed against the Go client's.
 *
 * Usage: WireDumpProxy <listenPort> <targetPort>
 */
public final class WireDumpProxy {
    private static final int DUMP_LIMIT = 96;

    private WireDumpProxy() {
    }

    public static void main(String[] args) throws Exception {
        int listenPort = Integer.parseInt(args[0]);
        int targetPort = Integer.parseInt(args[1]);
        try (ServerSocket listener = new ServerSocket(listenPort)) { // nosemgrep: java.lang.security.audit.crypto.unencrypted-socket.unencrypted-socket -- test fixture only; a localhost port probe or wire-dump proxy inside the acceptance container
            System.out.println("PROXY_READY " + listenPort + " -> " + targetPort);
            System.out.flush();
            while (true) {
                Socket client = listener.accept();
                Socket target = new Socket("localhost", targetPort); // nosemgrep: java.lang.security.audit.crypto.unencrypted-socket.unencrypted-socket -- test fixture only; a localhost port probe or wire-dump proxy inside the acceptance container
                String pair = "pair" + client.getPort();
                System.out.println(pair + " OPEN client=" + client.getRemoteSocketAddress()
                        + " -> " + target.getRemoteSocketAddress());
                System.out.flush();
                pipe(client.getInputStream(), target.getOutputStream(), pair + " C->S");
                pipe(target.getInputStream(), client.getOutputStream(), pair + " S->C");
            }
        }
    }

    private static void pipe(InputStream in, OutputStream out, String label) {
        Thread thread = new Thread(() -> {
            byte[] buffer = new byte[65536];
            int dumped = 0;
            try {
                int n;
                while ((n = in.read(buffer)) >= 0) {
                    if (dumped < 40 && n > 0) {
                        StringBuilder hex = new StringBuilder();
                        int limit = Math.min(n, 48);
                        for (int i = 0; i < limit; i++) {
                            hex.append(String.format("%02x", buffer[i]));
                        }
                        System.out.println("[" + label + "#" + (++dumped) + "] len=" + n
                                + " st=" + String.format("%02x", buffer[0])
                                + " hex=" + hex + (limit < n ? "..." : ""));
                        System.out.flush();
                    }
                    out.write(buffer, 0, n);
                    out.flush();
                }
            } catch (Exception pipeFailure) {
                System.out.println("[" + label + "] PIPE ERROR: " + pipeFailure);
            } finally {
                System.out.println("[" + label + "] pipe exiting");
                System.out.flush();
                try { in.close(); } catch (Exception ignore) {}
                try { out.close(); } catch (Exception ignore) {}
            }
        }, label);
        thread.setDaemon(true);
        thread.start();
    }
}
