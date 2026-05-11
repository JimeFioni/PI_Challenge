"""
PI Data Engineer Challenge 2026 — Tests
Verifica: descarga CSV, deduplicación, integridad de datos, pipeline completo.
"""

import csv
import io
import os
import json
import tempfile
import unittest
from datetime import datetime
from unittest.mock import patch, MagicMock

# ── Ajustar path para imports ─────────────────────────────────────────────────
import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from src.etl_pipeline import dedup_rows


# ─────────────────────────────────────────────────────────────────────────────
# TEST 1: Deduplicación
# ─────────────────────────────────────────────────────────────────────────────
class TestDeduplication(unittest.TestCase):

    def test_no_duplicates(self):
        rows = [
            {"ID": "1", "MUESTRA": "A", "RESULTADO": "POS"},
            {"ID": "2", "MUESTRA": "B", "RESULTADO": "NEG"},
        ]
        unique, dupes = dedup_rows(rows)
        self.assertEqual(len(unique), 2)
        self.assertEqual(dupes, 0)

    def test_exact_duplicates_keeps_last(self):
        """Conserva el último según posición en el batch."""
        rows = [
            {"ID": "1", "MUESTRA": "A", "RESULTADO": "POS", "EXTRA": "primero"},
            {"ID": "1", "MUESTRA": "A", "RESULTADO": "POS", "EXTRA": "ultimo"},
        ]
        unique, dupes = dedup_rows(rows)
        self.assertEqual(len(unique), 1)
        self.assertEqual(dupes, 1)
        # Debe conservar el último
        self.assertEqual(unique[0]["EXTRA"], "ultimo")

    def test_triplicate_keeps_last(self):
        rows = [
            {"ID": "X", "MUESTRA": "M", "RESULTADO": "R", "V": "1"},
            {"ID": "X", "MUESTRA": "M", "RESULTADO": "R", "V": "2"},
            {"ID": "X", "MUESTRA": "M", "RESULTADO": "R", "V": "3"},
        ]
        unique, dupes = dedup_rows(rows)
        self.assertEqual(len(unique), 1)
        self.assertEqual(dupes, 2)
        self.assertEqual(unique[0]["V"], "3")

    def test_different_resultado_not_deduped(self):
        """Mismo ID y MUESTRA pero RESULTADO diferente → NO son duplicados."""
        rows = [
            {"ID": "1", "MUESTRA": "A", "RESULTADO": "POS"},
            {"ID": "1", "MUESTRA": "A", "RESULTADO": "NEG"},
        ]
        unique, dupes = dedup_rows(rows)
        self.assertEqual(len(unique), 2)
        self.assertEqual(dupes, 0)

    def test_empty_batch(self):
        unique, dupes = dedup_rows([])
        self.assertEqual(len(unique), 0)
        self.assertEqual(dupes, 0)

    def test_mixed_duplicates(self):
        rows = [
            {"ID": "1", "MUESTRA": "A", "RESULTADO": "POS"},   # dup A
            {"ID": "2", "MUESTRA": "B", "RESULTADO": "NEG"},   # único
            {"ID": "1", "MUESTRA": "A", "RESULTADO": "POS"},   # dup A (último)
            {"ID": "3", "MUESTRA": "C", "RESULTADO": "IND"},   # único
            {"ID": "3", "MUESTRA": "C", "RESULTADO": "IND"},   # dup C (último)
        ]
        unique, dupes = dedup_rows(rows)
        self.assertEqual(len(unique), 3)
        self.assertEqual(dupes, 2)

    def test_no_information_loss(self):
        """Los grupos únicos deben conservarse todos después de dedup."""
        rows = [
            {"ID": "1", "MUESTRA": "A", "RESULTADO": "POS"},
            {"ID": "1", "MUESTRA": "A", "RESULTADO": "POS"},
            {"ID": "2", "MUESTRA": "B", "RESULTADO": "NEG"},
        ]
        unique, _ = dedup_rows(rows)
        keys_before = {(r["ID"], r["MUESTRA"], r["RESULTADO"]) for r in rows}
        keys_after  = {(r["ID"], r["MUESTRA"], r["RESULTADO"]) for r in unique}
        self.assertEqual(keys_before, keys_after, "No debe haber pérdida de grupos únicos")


# ─────────────────────────────────────────────────────────────────────────────
# TEST 2: Descarga del CSV
# ─────────────────────────────────────────────────────────────────────────────
class TestCSVDownload(unittest.TestCase):

    @patch("src.downloader.requests.get")
    def test_download_creates_file(self, mock_get):
        """Verifica que download_csv crea el archivo correctamente."""
        mock_resp         = MagicMock()
        mock_resp.status_code = 200
        mock_resp.iter_content.return_value = [b"ID,MUESTRA,RESULTADO\n1,A,POS\n"]
        mock_resp.raise_for_status.return_value = None
        mock_get.return_value = mock_resp

        with tempfile.NamedTemporaryFile(suffix=".csv", delete=False) as f:
            tmp = f.name

        try:
            from src.downloader import download_csv
            result = download_csv("http://fake.url/test.csv", local_path=tmp, timeout=5)
            self.assertTrue(os.path.exists(result))
            with open(result) as f:
                content = f.read()
            self.assertIn("ID,MUESTRA,RESULTADO", content)
        finally:
            os.unlink(tmp)

    @patch("src.downloader.requests.get")
    def test_download_raises_on_http_error(self, mock_get):
        """Error HTTP debe propagarse."""
        mock_resp = MagicMock()
        mock_resp.raise_for_status.side_effect = Exception("404 Not Found")
        mock_get.return_value = mock_resp

        with self.assertRaises(Exception):
            from src.downloader import download_csv
            download_csv("http://fake.url/missing.csv", local_path="/tmp/test.csv", timeout=5)


# ─────────────────────────────────────────────────────────────────────────────
# TEST 3: Validación de CSV
# ─────────────────────────────────────────────────────────────────────────────
class TestCSVValidation(unittest.TestCase):

    def _csv_to_rows(self, content: str) -> list[dict]:
        reader = csv.DictReader(io.StringIO(content))
        return list(reader)

    def test_required_columns_present(self):
        content = "ID,MUESTRA,RESULTADO,FECHA_COPIA\n1,A,POS,\n"
        rows    = self._csv_to_rows(content)
        for col in ["ID", "MUESTRA", "RESULTADO"]:
            self.assertIn(col, rows[0].keys(), f"Columna requerida '{col}' ausente")

    def test_fecha_copia_initially_empty(self):
        """FECHA_COPIA debe venir vacía en el CSV fuente."""
        content = "ID,MUESTRA,RESULTADO,FECHA_COPIA\n1,A,POS,\n"
        rows    = self._csv_to_rows(content)
        self.assertEqual(rows[0]["FECHA_COPIA"].strip(), "")


# ─────────────────────────────────────────────────────────────────────────────
# TEST 4: Integridad post-dedup (simula validación de BD)
# ─────────────────────────────────────────────────────────────────────────────
class TestIntegrityChecks(unittest.TestCase):

    def test_unique_groups_preserved(self):
        """
        Simula el check de integridad:
        Los grupos únicos ANTES = grupos únicos DESPUÉS
        """
        original_rows = [
            {"ID": "1", "MUESTRA": "A", "RESULTADO": "POS"},
            {"ID": "1", "MUESTRA": "A", "RESULTADO": "POS"},   # dup
            {"ID": "2", "MUESTRA": "B", "RESULTADO": "NEG"},
            {"ID": "3", "MUESTRA": "C", "RESULTADO": "IND"},
            {"ID": "3", "MUESTRA": "C", "RESULTADO": "IND"},   # dup
        ]

        grupos_antes = {(r["ID"], r["MUESTRA"], r["RESULTADO"]) for r in original_rows}
        deduped, _   = dedup_rows(original_rows)
        grupos_despues = {(r["ID"], r["MUESTRA"], r["RESULTADO"]) for r in deduped}

        self.assertEqual(grupos_antes, grupos_despues,
                         "❌ PÉRDIDA DE INFORMACIÓN: grupos únicos antes ≠ después")
        print(f"✓ Grupos únicos preservados: {len(grupos_despues)}")

    def test_count_after_dedup(self):
        """Cantidad de filas después de dedup debe ser ≤ antes."""
        rows = [{"ID": str(i % 5), "MUESTRA": "M", "RESULTADO": "R"} for i in range(20)]
        unique, dupes = dedup_rows(rows)
        self.assertLessEqual(len(unique), len(rows))
        self.assertEqual(len(unique) + dupes, len(rows))


if __name__ == "__main__":
    unittest.main(verbosity=2)
