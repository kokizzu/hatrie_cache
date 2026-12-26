package hatCache

import "strings"

// This file is installed only in a private test copy. Both switches are
// constants so the unused branch disappears from each comparison build.
const fts087Prepare = false
const fts088Bound = false

var fts087Names, fts088Longest = func() ([]string, int) {
	names := make([]string, len(sqlCallFields))
	longest := 0
	for i, name := range sqlCallFields {
		names[i] = strings.ToUpper(name)
		longest = max(longest, len(names[i]))
	}
	return names, longest
}()

func fts087Suggest(field string) string {
	// Unquoted CALL identifiers are ASCII. Keep exact ties at distance two.
	if fts088Bound && len(field) > fts088Longest+2 {
		return ""
	}
	if !fts087Prepare {
		return nearestSQLName(field, sqlCallFields)
	}
	best := nearestSQLName(field, fts087Names)
	for i, folded := range fts087Names {
		if folded == best {
			return sqlCallFields[i]
		}
	}
	return ""
}
