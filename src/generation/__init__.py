"""Project 16 synthetic logistics data generator."""

def main() -> None:
    """Run the generator CLI lazily, so ``python -m generation.cli`` is warning-free."""
    from .cli import main as cli_main

    cli_main()
from .congestion import simulate_hub_congestion
from .hubs import generate_hubs
from .parcels import generate_parcels
from .tracking import generate_tracking_events

__all__ = [
    "generate_hubs",
    "generate_parcels",
    "simulate_hub_congestion",
    "generate_tracking_events",
    "main",
]
