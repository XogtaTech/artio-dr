package replication

import (
	"fmt"
	"strings"

	"github.com/xogtatech/artio-dr/artio-drd/internal/safepath"
)

// hdfsPathOf strips any scheme and authority, leaving the cluster-local path:
// "hdfs://nn:8020/warehouse/x" and "hdfs://nameservice1/warehouse/x" both
// become "/warehouse/x". It is for matching only (the scope filter); nothing
// that names a target is built from it — see sourceSegments.
//
// Paths reach the daemon in both forms. Inotify reports cluster-local paths,
// but the metastore stores fully qualified ones, and a handoff or a
// hand-written operation can carry either. Neither the filter nor the target
// path should depend on which.
func hdfsPathOf(sourcePath string) string {
	if idx := strings.Index(sourcePath, "://"); idx >= 0 {
		if slash := strings.Index(sourcePath[idx+3:], "/"); slash >= 0 {
			return sourcePath[idx+3+slash:]
		}
	}
	return sourcePath
}

// sourceSegments checks a path from the primary and returns its segments.
//
// The path is never cleaned: "/warehouse/../../etc/passwd" is an error, not
// "/etc/passwd", and so is every other spelling safepath refuses. A qualified
// path must be hdfs://; the HDFS sink reads from exactly one primary, so the
// authority carries nothing the target needs.
func sourceSegments(sourcePath string) ([]string, error) {
	scheme, _, rest, qualified := safepath.SplitQualified(sourcePath)
	if qualified && !strings.EqualFold(scheme, "hdfs") {
		return nil, &safepath.Error{Path: sourcePath, Reason: fmt.Sprintf("scheme %q is not hdfs", scheme)}
	}
	segments, err := safepath.Segments(rest, false)
	if err != nil {
		return nil, safepath.Relabel(err, sourcePath)
	}
	return segments, nil
}

// clusterLocal checks a path from the primary and returns it cluster-local.
// With beneath, the path must name something strictly beneath the root: it is
// about to be deleted, overwritten, renamed or re-stamped, and the root of the
// replicated namespace is never one of those.
func clusterLocal(sourcePath string, beneath bool) (string, error) {
	segments, err := sourceSegments(sourcePath)
	if err != nil {
		return "", err
	}
	if beneath && len(segments) == 0 {
		return "", &safepath.Error{Path: sourcePath,
			Reason: "names the replication root itself; delete, overwrite, rename and attribute changes apply only beneath it"}
	}
	return safepath.Join("/", segments), nil
}
