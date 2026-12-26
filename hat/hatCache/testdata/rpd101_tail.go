package hatCache

// Only reserve scalar batches likely to outgrow the existing buffer.
// A size miss must never reject a response or change error precedence.
func rpd101Capacity(tail CommandJournalTail, fallback int) int {
	n := len(tail.Entries)
	if n == 0 || (len(tail.Entries[0].Request.Value) < 64 && len(tail.Entries[n-1].Request.Value) < 64) {
		return fallback
	}
	size := len(commandJournalTailBinaryMagic) + binaryUvarintSize(tail.LastSequence) +
		binaryUvarintSize(tail.CompactedThrough) + binaryUvarintSize(uint64(tail.Limit)) +
		1 + binaryUvarintSize(uint64(n))
	for i := range tail.Entries {
		record := &tail.Entries[i]
		if record.Sequence == 0 || len(record.Request.Values) != 0 || len(record.Request.Pairs) != 0 {
			return fallback
		}
		fields, err := commandJournalRequestBinarySize(record.Request, 0, 0)
		size += binaryUvarintSize(record.Sequence)
		if err != nil || fields > int64(maxCommandJournalTailResponseBytes-size) {
			return fallback
		}
		size += int(fields)
	}
	return max(size, fallback)
}
