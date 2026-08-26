package replication

import (
	"regexp"
	"strings"
)

type PathFilter struct {
	includes []*regexp.Regexp
	excludes []*regexp.Regexp
}

func NewPathFilter(includeGlobs, excludeGlobs []string) (*PathFilter, error) {
	filter := &PathFilter{}
	var err error
	filter.includes, err = compileGlobs(includeGlobs)
	if err != nil {
		return nil, err
	}
	filter.excludes, err = compileGlobs(excludeGlobs)
	if err != nil {
		return nil, err
	}
	return filter, nil
}

func (filter *PathFilter) ShouldReplicate(path string) bool {
	if filter == nil {
		return true
	}
	// Globs are written in cluster-local terms, so an authority must not
	// decide scope: "/warehouse/**" covers hdfs://nn:8020/warehouse/x too.
	path = hdfsPathOf(path)
	included := len(filter.includes) == 0
	for _, pattern := range filter.includes {
		if pattern.MatchString(path) {
			included = true
			break
		}
	}
	if !included {
		return false
	}
	for _, pattern := range filter.excludes {
		if pattern.MatchString(path) {
			return false
		}
	}
	return true
}

func compileGlobs(globs []string) ([]*regexp.Regexp, error) {
	patterns := make([]*regexp.Regexp, 0, len(globs))
	for _, glob := range globs {
		var expression strings.Builder
		expression.WriteString("^")
		for index := 0; index < len(glob); {
			switch glob[index] {
			case '*':
				if index+1 < len(glob) && glob[index+1] == '*' {
					if index+2 == len(glob) && strings.HasSuffix(expression.String(), "/") {
						// A trailing "/**" covers the subtree AND the prefix
						// itself: include "/sales/**" must scope the sales
						// database node (/sales), not just everything beneath
						// it, or the root object of an included tree is
						// orphaned on DR while its children replicate.
						stripped := strings.TrimSuffix(expression.String(), "/")
						expression.Reset()
						expression.WriteString(stripped)
						expression.WriteString("(?:/.*)?")
					} else {
						expression.WriteString(".*")
					}
					index += 2
				} else {
					expression.WriteString("[^/]*")
					index++
				}
			case '?':
				expression.WriteString("[^/]")
				index++
			default:
				expression.WriteString(regexp.QuoteMeta(string(glob[index])))
				index++
			}
		}
		expression.WriteString("$")
		pattern, err := regexp.Compile(expression.String())
		if err != nil {
			return nil, err
		}
		patterns = append(patterns, pattern)
	}
	return patterns, nil
}
