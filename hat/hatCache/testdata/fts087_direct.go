package hatCache

import "strings"

const fts087Prepare = false
const fts088Bound = false

var fts087Names, fts088Longest = func() ([]string, int) {
	var names []string
	if fts087Prepare {
		names = make([]string, len(sqlCallFields))
	}
	longest := 0
	for i, name := range sqlCallFields {
		longest = max(longest, len(name)) // CALL field names are ASCII.
		if fts087Prepare {
			names[i] = strings.ToUpper(name)
		}
	}
	return names, longest
}()

func fts087Suggest(field string) string {
	if fts088Bound && len(field) > fts088Longest+2 {
		return ""
	}
	field = strings.ToUpper(field)
	winner, best := -1, 3
	for i := range sqlCallFields {
		var candidate string
		if fts087Prepare {
			candidate = fts087Names[i]
		} else {
			candidate = strings.ToUpper(sqlCallFields[i])
		}
		distance := sqlEditDistance(field, candidate)
		if distance < best {
			winner, best = i, distance
		} else if distance == best {
			winner = -1
		}
	}
	if winner < 0 {
		return ""
	}
	return sqlCallFields[winner]
}
