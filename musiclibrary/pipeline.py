"""
UpdatePipeline — thin OOP wrapper around ``musiclibrary.update.main`` (Phase 4).

Keeps update orchestration in one place without rewriting the procedural
pipeline. Later phases can move steps into methods that use API clients.
"""
from __future__ import annotations

from typing import Optional

from musiclibrary.config import Config, get_config


class UpdatePipeline:
    """
    Run first-time setup and incremental library updates.

    Delegates to :func:`musiclibrary.update.main` so behavior stays parity-identical.
    """

    def __init__(self, config: Optional[Config] = None):
        self.config = config or get_config()

    @classmethod
    def from_config(cls, config: Optional[Config] = None) -> "UpdatePipeline":
        return cls(config or get_config())

    def run(
        self,
        *,
        update: bool = False,
        import_csv: bool = False,
        reset: bool = False,
    ) -> None:
        """
        Execute the update / setup pipeline.

        Args:
            update: Force the update path (``--update``).
            import_csv: Also import CSV when the pipeline would do so.
            reset: Clear ``executed_functions`` tracking before running.
        """
        # Lazy import: update pulls in many helpers at module load.
        from musiclibrary.update import main as functions_main

        functions_main(
            update,
            import_csv,
            reset,
            db_name=self.config.database_name,
        )
