import unittest

import bloom_restore_frames as frames
import phrase_upsert_frames as phrase


class BloomFrameTests(unittest.TestCase):
    def test_sql_frame_requires_exact_package_and_symbol(self):
        package = "hatrie_cache/hat/hatSql."
        for name in ("encodeSQLRowBinaryDelta", "DecodeSQLRowBinaryDelta"):
            other = self.example().replace(frames.ROOT, name)
            data = other.replace(frames.PACKAGE, package).replace("0x88", "0x98")
            self.assertEqual(frames.frame_size(other + data, name, package=package), 160)
            for bad in (other, data + data, data.replace(name, name + "Helper")):
                with self.assertRaises(ValueError):
                    frames.frame_size(bad, name, package=package)

    def test_phrase_storage_isolation(self):
        self.assertNotEqual(phrase.PACKED.receipt, phrase.SPEC.receipt)
        self.assertEqual(phrase.PACKED.cells, phrase.SPEC.cells)
        self.assertIn("CHU13PackedBoundaries", phrase.PACKED.required)
        self.assertIn("CHU13Packed", phrase.PACKED.test_pattern)

    def test_phrase_upsert_frame(self):
        symbol = "(*TokenPostingsIndex).Upsert"
        data = self.example().replace(frames.ROOT, symbol)
        self.assertEqual(frames.frame_size(data, symbol), 144)
        for bad in (data + data, data.replace("SUBQ $0x88", "ADDQ $0x88"), ""):
            with self.assertRaises(ValueError):
                frames.frame_size(bad, symbol)

    def example(self, helper="ValidateBloomFilterSnapshot"):
        return ("TEXT hatrie_cache/hat/hatDataStructure.NewBloomFilterFromSnapshot(SB) file.go\n"
                "  a  PUSHQ BP\n  b  MOVQ SP, BP\n  c  SUBQ $0x88, SP\n"
                f"  d  CALL hatrie_cache/hat/hatDataStructure.{helper}(SB)\n"
                f"TEXT hatrie_cache/hat/hatDataStructure.{helper}(SB) file.go\n"
                "  a  PUSHQ BP\n  b  MOVQ SP, BP\n  c  SUBQ $0x50, SP\n")

    def test_inspection_cannot_start_timing_or_instrumented_builds(self):
        for flags in ({}, {"parity_only": True, "race": True}, {"parity_only": True, "heap": True}):
            with self.assertRaisesRegex(ValueError, "ordinary parity"):
                frames.paired_binaries(frames.RPD197, frames.bloom_restore_overlay,
                                       inspect_binary=self.fail, **flags)

    def test_primary_and_overlay(self):
        self.assertEqual(frames.measure(self.example(), "primary"), (144, 88))
        reuse = self.example("decodeBloomSnapshot")
        self.assertEqual(frames.measure(reuse, "reuse"), (144, 88))
        with self.assertRaises(ValueError):
            frames.measure(reuse, "primary")

    def test_reject_ambiguous_or_missing_prologue_and_call(self):
        source = self.example()
        for bad in (source + source, source.replace("CALL ", "JMP "),
                    source.replace("SUBQ $0x88", "ADDQ $0x88"), ""):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                frames.measure(bad, "primary")

    def test_frame_tradeoffs(self):
        self.assertTrue(frames.fits((144, 88), (144, 88)))
        self.assertTrue(frames.fits((144, 88), (128, 72)))
        self.assertFalse(frames.fits((144, 88), (160, 72)))
        self.assertFalse(frames.fits((144, 88), (128, 104)))
