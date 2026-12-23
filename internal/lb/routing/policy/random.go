package policy

import "math/rand"

// RandomFrom randomly selects one tag from the supplied compatible tags.
// Each tag has equal probability regardless of ring size or target weight.
// An empty mask yields no selection. Routing handles wake and fallback.
func RandomFrom(tags []string) string {
	if len(tags) == 0 {
		return ""
	}

	index := rand.Intn(len(tags))
	return tags[index]
}
