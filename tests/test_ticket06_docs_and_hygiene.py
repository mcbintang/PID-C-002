import py_compile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class Ticket06DocsAndHygieneTests(unittest.TestCase):
    def test_all_python_files_compile_cleanly(self):
        for folder in ("src", "src/dags", "scripts", "tests"):
            for py_file in (ROOT / folder).glob("*.py"):
                py_compile.compile(str(py_file), doraise=True)

    def test_no_hardcoded_pid2b_root_password_in_code_or_compose(self):
        targets = (
            list((ROOT / "src").glob("*.py"))
            + list((ROOT / "src" / "dags").glob("*.py"))
            + list((ROOT / "scripts").glob("*.py"))
            + [ROOT / "docker-compose.yml", ROOT / ".env.example"]
        )
        for path in targets:
            text = path.read_text(encoding="utf-8")
            self.assertNotIn("pid2b_root", text, f"Hardcoded password found in {path.name}")

    def test_readme_root_has_unified_startup_instructions_without_broken_subdir(self):
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        self.assertNotIn('cd "Tugas Akhir"', readme)
        for token in (".env.example", "docker compose up", "http://localhost:5000", "http://localhost:8080", "pid2b_etl", "scripts/verify.sh"):
            self.assertIn(token, readme, f"README.md missing {token}")

    def test_verify_script_distinguishes_phase1_and_full_pipeline(self):
        script = (ROOT / "scripts" / "verify.sh").read_text(encoding="utf-8")
        self.assertIn("FASE 1", script)
        self.assertIn("PIPELINE PENUH", script)
        self.assertIn("scripts.verify_e2e", script)
        self.assertIn("pid2b_etl", script)

    def test_laporan_and_refleksi_local_skeletons_exist_with_mandatory_sections(self):
        laporan = (ROOT / "laporan.md").read_text(encoding="utf-8")
        for heading in (
            "Diagram Arsitektur",
            "Skema Pesan",
            "Star Schema",
            "Data Quality",
            "Tantangan Signature",
            "Tiga Temuan Berbasis Data",
            "Penggunaan AI",
        ):
            self.assertIn(heading, laporan, f"laporan.md missing section: {heading}")

        refleksi_files = sorted((ROOT / "refleksi").glob("*.md"))
        self.assertGreaterEqual(len(refleksi_files), 3)
        self.assertLessEqual(len(refleksi_files), 4)


if __name__ == "__main__":
    unittest.main()
