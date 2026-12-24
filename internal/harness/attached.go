package harness

import (
	"strings"

	"agent-sandbox/internal/model"
)

// AttachedUploads are the files in uploads/ the messages in s list as attached (WithAttachments), as
// paths in the workspace. A run's task may hold several messages, each with its list.
func AttachedUploads(s string) (paths []string) {
	lists := strings.Split(s, attachmentsHeader)
	for _, list := range lists[1:] {
		for i, l := range strings.Split(list, "\n") {
			if i > 0 {
				var item bool
				if l, item = strings.CutPrefix(l, "- "); !item {
					break
				}
			}
			if l = strings.TrimSpace(l); !AttachmentPath(l) {
				break
			}
			if p := strings.TrimPrefix(l, "/workspace/"); strings.HasPrefix(p, model.UploadsDir) {
				paths = append(paths, p)
			}
		}
	}
	return paths
}
