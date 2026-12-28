package hatCache

import "net/http"

// Only installed in the isolated entries route comparison.
func writeEntriesDirect(w http.ResponseWriter, page MonitoringEntriesResponse) {
	data, err := page.MarshalJSON()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	data = append(data, '\n')
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}
