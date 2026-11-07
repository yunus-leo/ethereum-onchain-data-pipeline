
import ast
import unittest
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def load_validation_function():
    """Load the actual validation function from the pipeline."""

    source_path = (
        PROJECT_ROOT / "scripts" / "load_block_data.py"
    )

    source = source_path.read_text(encoding="utf-8")
    tree = ast.parse(source)

    function_node = next(
        node for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "validate_parent_hash"
    )

    namespace = {}

    exec(
        compile(
            ast.Module(
                body=[function_node],
                type_ignores=[],
            ),
            filename=str(source_path),
            mode="exec",
        ),
        namespace,
    )

    return namespace["validate_parent_hash"]


class TestChainContinuity(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.validate = staticmethod(load_validation_function())

    def test_valid_parent_hash(self):
        result = self.validate(
            101,
            "0xabc123",
            "0xabc123",
        )

        self.assertTrue(result)

    def test_invalid_parent_hash(self):
        with self.assertRaises(RuntimeError):
            self.validate(
                101,
                "0xabc123",
                "0xdef456",
            )

    def test_missing_previous_block(self):
        with self.assertRaises(RuntimeError):
            self.validate(
                101,
                "0xabc123",
                None,
            )


if __name__ == "__main__":
    unittest.main()
