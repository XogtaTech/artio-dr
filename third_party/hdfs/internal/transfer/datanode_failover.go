package transfer

import (
	"sync"
	"time"
)

// datanodeFailureTTL bounds how long a recorded datanode failure deprioritizes
// a node. After the TTL elapses, the node is treated as healthy again and stale
// entries are evicted so decommissioned nodes do not leak memory.
const datanodeFailureTTL = 5 * time.Minute

// datanodeFailures is a global map of address to the last recorded failure.
var datanodeFailures = make(map[string]time.Time)
var datanodeFailuresLock sync.RWMutex

// a datanodeFailover provides some common code for trying multiple datanodes
// in the context of a single operation on a single block.
type datanodeFailover struct {
	datanodes       []string
	currentDatanode string
	err             error
}

func newDatanodeFailover(datanodes []string) *datanodeFailover {
	return &datanodeFailover{
		datanodes:       datanodes,
		currentDatanode: "",
		err:             nil,
	}
}

func (df *datanodeFailover) recordFailure(err error) {
	df.err = err
	if df.currentDatanode == "" {
		return
	}

	now := time.Now()
	datanodeFailuresLock.Lock()
	datanodeFailures[df.currentDatanode] = now
	// Opportunistically prune expired entries if the map grows large.
	if len(datanodeFailures) > 64 {
		for addr, failedAt := range datanodeFailures {
			if now.Sub(failedAt) >= datanodeFailureTTL {
				delete(datanodeFailures, addr)
			}
		}
	}
	datanodeFailuresLock.Unlock()
}

// clearFailure drops the recorded failure for the datanode we just used
// successfully. Failures are only hints for ordering candidates; they should
// not permanently demote a node that has recovered.
func (df *datanodeFailover) clearFailure() {
	if df.currentDatanode == "" {
		return
	}

	// Fast path: most block reads succeed against healthy nodes with no
	// recorded failure, so avoid taking the exclusive lock.
	datanodeFailuresLock.RLock()
	_, exists := datanodeFailures[df.currentDatanode]
	datanodeFailuresLock.RUnlock()
	if !exists {
		return
	}

	datanodeFailuresLock.Lock()
	delete(datanodeFailures, df.currentDatanode)
	datanodeFailuresLock.Unlock()
}

func (df *datanodeFailover) next() string {
	if df.numRemaining() == 0 {
		return ""
	}

	var picked = -1
	var oldestFailure time.Time
	now := time.Now()

	datanodeFailuresLock.RLock()
	for i, address := range df.datanodes {
		failedAt, hasFailed := datanodeFailures[address]
		if !hasFailed || now.Sub(failedAt) >= datanodeFailureTTL {
			picked = i
			break
		} else if oldestFailure.IsZero() || failedAt.Before(oldestFailure) {
			picked = i
			oldestFailure = failedAt
		}
	}
	datanodeFailuresLock.RUnlock()

	address := df.datanodes[picked]
	df.datanodes = append(df.datanodes[:picked], df.datanodes[picked+1:]...)

	df.currentDatanode = address
	return address
}

func (df *datanodeFailover) numRemaining() int {
	return len(df.datanodes)
}

func (df *datanodeFailover) lastError() error {
	return df.err
}
