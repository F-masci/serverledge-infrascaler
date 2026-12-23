package policy

import (
	"slices"
	"strings"

	"github.com/serverledge-faas/serverledge/internal/lb/mab"
	"github.com/serverledge-faas/serverledge/internal/logging"
)

// selectMAB asks the function's bandit to choose among compatible tags, including
// wakeable rings. Resolve invalid decisions immediately to release the pending arm.
// Routing handles wake, fallback and feedback for valid selections.
func (b Selector) selectMAB(funcName string, compatibleTags []string, ctx *mab.Context) string {
	logging.L().Debug("MAB selecting arm",
		"function", funcName,
		"compatible_tags", strings.Join(compatibleTags, ","),
		"has_context", ctx != nil,
	)

	bandit := mab.GlobalBanditManager.GetBandit(funcName)

	// The MAB sees only the actions currently allowed for this function.
	selectedTag := bandit.SelectArmFrom(ctx, compatibleTags)
	logging.L().Debug("MAB selected arm",
		"function", funcName,
		"selected_tag", selectedTag,
		"compatible_tags", strings.Join(compatibleTags, ","),
	)

	// SelectArmFrom should never return a masked-out arm.
	// Keep this validation as a defensive check.
	if slices.Contains(compatibleTags, selectedTag) {
		// Update archRRIndex to maintain consistency if the mode changes.
		for i, tag := range b.Order {
			if tag == selectedTag {
				*b.Cursor = (i + 1) % len(b.Order)
				break
			}
		}

		return selectedTag
	}

	logging.L().Warn("MAB returned invalid masked selection; rejecting",
		"function", funcName,
		"selected_tag", selectedTag,
		"compatible_tags", strings.Join(compatibleTags, ","),
	)

	bandit.ResolveSelection(
		selectedTag,
		"",
		ctx,
		nil,
		nil,
	)

	return ""
}
