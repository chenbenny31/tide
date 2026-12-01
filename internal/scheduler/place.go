package scheduler

import "tide/internal/api"

// Place picks a slot for the next pending replica (§7, Placement):
// the alive node with the fewest bindings, ties by smallest node_id,
// then the smallest free slot on that node.
func Place(s api.ClusterState) (nodeID string, slot int, ok bool) {
	// node_id -> slot indexes already bound on that node
	used := map[string]map[int]bool{}
	for _, b := range s.Bindings {
		if used[b.NodeID] == nil {
			used[b.NodeID] = map[int]bool{}
		}
		used[b.NodeID][b.Slot] = true
	}

	best := ""
	for id, n := range s.Nodes {
		if n.Status != api.NodeAlive || len(used[id]) >= n.Slots {
			continue
		}
		if best == "" {
			best = id
			continue
		}
		fewer := len(used[id]) < len(used[best])
		tie := len(used[id]) == len(used[best]) && id < best
		if fewer || tie {
			best = id
		}
	}
	if best == "" {
		return "", 0, false
	}

	for slot = 0; slot < s.Nodes[best].Slots; slot++ {
		if !used[best][slot] {
			return best, slot, true
		}
	}
	return "", 0, false
}
