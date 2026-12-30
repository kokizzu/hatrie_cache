import unittest

from audit_catalog_adoption import inventories, read, reconcile, verify_summary


class AdoptionTests(unittest.TestCase):
    def test_lucene_17219_has_one_ordinal_writer(self):
        aliases = {"FTS-229", "FTS-256"}
        rows = [line.split("|")[2].split()
                for line in read("CATALOG_ADOPTION.md").splitlines()
                if line.startswith("|") and aliases.intersection(line.split("|")[2].split())]
        self.assertEqual([aliases.intersection(row) for row in rows], [aliases])

    def test_inventory_summary_tracks_all_sources(self):
        catalogs = inventories()
        document = read("INSPIRATION_CROSSWALK.md")
        verify_summary(catalogs, document)
        for name in catalogs:
            with self.subTest(source=name), self.assertRaises(ValueError):
                verify_summary({**catalogs, name: catalogs[name] | {"new-id"}}, document)

    sources = {"CH-014", "CH-014b", "CH-07", "CH-14"}
    cache = "| decompression | CH-014 CH-07 | eligible | CP4183 | tested cache |"
    queue = "| mutation | CH-014b CH-14 | represented | CP4183 | queue exists |"

    def check(self, *rows):
        return reconcile(self.sources, "\n".join(rows), {"CP4183"})

    def test_incomplete_is_unknown_even_with_no_ready_rows(self):
        audit = self.check(self.queue)
        self.assertEqual(audit.missing, {"CH-014", "CH-07"})
        self.assertIsNone(audit.eligible)

    def test_multiple_ids_for_one_owner(self):
        audit = self.check(self.cache, self.queue)
        self.assertEqual(audit.eligible, 1)
        self.assertEqual(audit.edges, 4)

    def test_one_source_can_cover_two_owners(self):
        audit = self.check(self.cache, self.queue.replace("CH-14", "CH-14 CH-07"))
        self.assertEqual(audit.edges, 5)
        self.assertEqual(audit.eligible, 1)

    def test_unresolved_blocks_count(self):
        self.assertIsNone(self.check(self.cache, self.queue.replace("represented", "unresolved")).eligible)

    def test_duplicate_owner(self):
        with self.assertRaises(ValueError):
            self.check(self.cache, self.cache.replace("eligible", "held"))

    def test_invalid_evidence_or_identity(self):
        for value in ("CH-99", "CH-07 CH-07", ""):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.check(self.cache.replace("CH-014 CH-07", value))
        for old, new in (("CP4183", "CP9999"), ("eligible", "checked"), ("tested cache", "")):
            with self.subTest(field=old), self.assertRaises(ValueError):
                self.check(self.cache.replace(old, new))

    def test_malformed_row(self):
        with self.assertRaises(ValueError):
            self.check(self.cache, self.queue.rstrip("|"))
