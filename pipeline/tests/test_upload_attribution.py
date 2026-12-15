import ast
import unittest
from pathlib import Path


_source = Path(__file__).resolve().with_name('gha_finish.py')
if not _source.exists():
    _source = Path(__file__).resolve().parents[1] / 'gha_finish.py'
_tree = ast.parse(_source.read_text(encoding='utf-8'))
_function = next(node for node in _tree.body
                 if isinstance(node, ast.FunctionDef) and node.name == 'uploaded_bytes')
_namespace = {}
exec(compile(ast.Module(body=[_function], type_ignores=[]), '<uploaded_bytes>', 'exec'),
     _namespace)
uploaded_bytes = _namespace['uploaded_bytes']


class AttributionTest(unittest.TestCase):
    def test_only_parts_from_this_run(self):
        parts = [dict(plain_size=7), dict(plain_size=5, upload_run='now')]
        manifest = dict(parts=parts, done=True, measured_run='now', total_size=12)
        self.assertEqual(uploaded_bytes(manifest, 'now'), 5)
        self.assertIsNone(uploaded_bytes(manifest, 'previous'))
        parts[0]['upload_run'] = 'now'
        self.assertEqual(uploaded_bytes(manifest, 'now'), 12)
        self.assertEqual(uploaded_bytes(dict(manifest, measured_run='next'), 'next'), 0)
        for change in (dict(total_size=13), dict(done=False), dict(measured_run=None)):
            self.assertIsNone(uploaded_bytes(dict(manifest, **change), 'now'))
