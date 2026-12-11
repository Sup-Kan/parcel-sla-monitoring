"""Canonical status transition rules for the generated dataset."""

ALLOWED_TRANSITIONS = {
    "CREATED": ["PICKED"],
    "PICKED": ["IN_TRANSIT"],
    "IN_TRANSIT": ["IN_TRANSIT", "OUT_FOR_DELIVERY"],
    "OUT_FOR_DELIVERY": ["DELIVERED", "FAILED"],
    "DELIVERED": [],
    "FAILED": ["RETURNED"],
    "RETURNED": [],
}
