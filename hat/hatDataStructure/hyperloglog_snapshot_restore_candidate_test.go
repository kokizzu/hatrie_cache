package hatDataStructure

import (
	"encoding/base64"
	"errors"
	"reflect"
	"testing"
)

func TestHyperLogLogSnapshotRestoreCandidateParity(t *testing.T) {
	const precision = uint8(10)
	registerCount := hyperLogLogRegisterCount(precision)
	zeroRegisters := make([]byte, registerCount)
	validRegisters := make([]byte, registerCount)
	validRegisters[0] = 1
	validRegisters[17] = 5
	validRegisters[registerCount-1] = hyperLogLogMaxRank(precision)

	corruptBase64 := base64.StdEncoding.EncodeToString(zeroRegisters)
	corruptBase64 = "!" + corruptBase64[1:]
	invalidRank := append([]byte(nil), zeroRegisters...)
	invalidRank[0] = hyperLogLogMaxRank(precision) + 1
	twoNonZero := append([]byte(nil), zeroRegisters...)
	twoNonZero[0], twoNonZero[1] = 1, 1

	cases := []struct {
		name     string
		snapshot HyperLogLogSnapshot
	}{
		{name: "empty", snapshot: HyperLogLogSnapshot{Precision: precision}},
		{name: "zero-registers", snapshot: HyperLogLogSnapshot{Precision: precision, Registers: base64.StdEncoding.EncodeToString(zeroRegisters)}},
		{name: "valid-sparse", snapshot: HyperLogLogSnapshot{Precision: precision, Observations: 3, Registers: base64.StdEncoding.EncodeToString(validRegisters)}},
		{name: "saturated-observations", snapshot: HyperLogLogSnapshot{Precision: precision, Observations: ^uint64(0), Registers: base64.StdEncoding.EncodeToString(validRegisters)}},
		{name: "precision-error-precedence", snapshot: HyperLogLogSnapshot{Precision: MinHyperLogLogPrecision - 1, Registers: "A"}},
		{name: "invalid-base64-size", snapshot: HyperLogLogSnapshot{Precision: precision, Registers: "A"}},
		{name: "invalid-base64-data", snapshot: HyperLogLogSnapshot{Precision: precision, Registers: corruptBase64}},
		{name: "register-length", snapshot: HyperLogLogSnapshot{Precision: precision, Registers: base64.StdEncoding.EncodeToString([]byte{0})}},
		{name: "register-rank", snapshot: HyperLogLogSnapshot{Precision: precision, Observations: 1, Registers: base64.StdEncoding.EncodeToString(invalidRank)}},
		{name: "nonzero-exceeds-observations", snapshot: HyperLogLogSnapshot{Precision: precision, Observations: 1, Registers: base64.StdEncoding.EncodeToString(twoNonZero)}},
		{name: "observations-with-zero-registers", snapshot: HyperLogLogSnapshot{Precision: precision, Observations: 1, Registers: base64.StdEncoding.EncodeToString(zeroRegisters)}},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			want, wantErr := hyperLogLogSnapshotRestoreReference(tc.snapshot)
			candidate, candidateErr := hyperLogLogSnapshotDecodeOnceCandidate(tc.snapshot)
			production, productionErr := NewHyperLogLogFromSnapshot(tc.snapshot)
			assertHyperLogLogSnapshotRestoreEqual(t, "candidate", candidate, candidateErr, want, wantErr)
			assertHyperLogLogSnapshotRestoreEqual(t, "production", production, productionErr, want, wantErr)
		})
	}
}

func hyperLogLogSnapshotRestoreReference(snapshot HyperLogLogSnapshot) (HyperLogLog, error) {
	if err := validateHyperLogLogSnapshotReference(snapshot); err != nil {
		return HyperLogLog{}, err
	}
	raw, err := base64.StdEncoding.DecodeString(snapshot.Registers)
	if err != nil {
		return HyperLogLog{}, err
	}
	out := HyperLogLog{precision: snapshot.Precision, observations: snapshot.Observations}
	if len(raw) == 0 || (snapshot.Observations == 0 && !hyperLogLogRawHasRegisters(raw)) {
		return out, nil
	}
	out.registers = append([]uint8(nil), raw...)
	out.rebuildSummary()
	return out, nil
}

func validateHyperLogLogSnapshotReference(snapshot HyperLogLogSnapshot) error {
	if err := ValidateHyperLogLogPrecision(snapshot.Precision); err != nil {
		return err
	}
	size, ok := hllBase64DecodedSize(snapshot.Registers)
	if !ok {
		return errors.New("hatriecache: invalid base64 encoding")
	}
	if size == 0 {
		if snapshot.Observations != 0 {
			return errors.New("hatriecache: empty hyperloglog registers have observations")
		}
		return nil
	}
	if size != hyperLogLogRegisterCount(snapshot.Precision) {
		return errors.New("hatriecache: invalid hyperloglog register length")
	}
	data, err := base64.StdEncoding.DecodeString(snapshot.Registers)
	if err != nil {
		return err
	}
	return validateHyperLogLogSnapshotRegisters(snapshot, data)
}

func hyperLogLogSnapshotDecodeOnceCandidate(snapshot HyperLogLogSnapshot) (HyperLogLog, error) {
	if err := ValidateHyperLogLogPrecision(snapshot.Precision); err != nil {
		return HyperLogLog{}, err
	}
	size, ok := hllBase64DecodedSize(snapshot.Registers)
	if !ok {
		return HyperLogLog{}, errors.New("hatriecache: invalid base64 encoding")
	}
	if size == 0 {
		if snapshot.Observations != 0 {
			return HyperLogLog{}, errors.New("hatriecache: empty hyperloglog registers have observations")
		}
		return HyperLogLog{precision: snapshot.Precision}, nil
	}
	if size != hyperLogLogRegisterCount(snapshot.Precision) {
		return HyperLogLog{}, errors.New("hatriecache: invalid hyperloglog register length")
	}
	raw, err := base64.StdEncoding.DecodeString(snapshot.Registers)
	if err != nil {
		return HyperLogLog{}, err
	}
	if err := validateHyperLogLogSnapshotRegisters(snapshot, raw); err != nil {
		return HyperLogLog{}, err
	}
	out := HyperLogLog{precision: snapshot.Precision, observations: snapshot.Observations}
	if snapshot.Observations == 0 && !hyperLogLogRawHasRegisters(raw) {
		return out, nil
	}
	out.registers = raw
	out.rebuildSummary()
	return out, nil
}

func validateHyperLogLogSnapshotRegisters(snapshot HyperLogLogSnapshot, registers []byte) error {
	maxRank := hyperLogLogMaxRank(snapshot.Precision)
	nonZero := uint64(0)
	for _, register := range registers {
		if register > maxRank {
			return errors.New("hatriecache: invalid hyperloglog register rank")
		}
		if register != 0 {
			nonZero++
		}
	}
	if nonZero > snapshot.Observations {
		return errors.New("hatriecache: hyperloglog snapshot has more nonzero registers than observations")
	}
	if snapshot.Observations > 0 && nonZero == 0 {
		return errors.New("hatriecache: observed hyperloglog snapshot has no registers")
	}
	return nil
}

func assertHyperLogLogSnapshotRestoreEqual(t *testing.T, path string, got HyperLogLog, gotErr error, want HyperLogLog, wantErr error) {
	t.Helper()
	if (gotErr == nil) != (wantErr == nil) {
		t.Fatalf("%s error = %v, reference error = %v", path, gotErr, wantErr)
	}
	if gotErr != nil {
		if reflect.TypeOf(gotErr) != reflect.TypeOf(wantErr) || gotErr.Error() != wantErr.Error() {
			t.Fatalf("%s error = (%T) %q, reference error = (%T) %q", path, gotErr, gotErr, wantErr, wantErr)
		}
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s state differs from reference: got %#v, want %#v", path, got, want)
	}
	if got.Count() != want.Count() {
		t.Fatalf("%s count = %d, reference count = %d", path, got.Count(), want.Count())
	}
}
