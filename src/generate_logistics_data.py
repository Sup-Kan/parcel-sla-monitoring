#!/usr/bin/env python3
"""Backward-compatible CLI entry point; implementation lives in src/generation/."""

from generation.cli import main
from generation.congestion import simulate_hub_congestion
from generation.hubs import generate_hubs
from generation.parcels import generate_parcels
from generation.rules import ALLOWED_TRANSITIONS
from generation.tracking import generate_tracking_events

__all__ = [
    "generate_hubs",
    "generate_parcels",
    "simulate_hub_congestion",
    "generate_tracking_events",
    "ALLOWED_TRANSITIONS",
    "main",
]

if __name__ == "__main__":
    main()
