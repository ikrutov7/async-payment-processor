"""Merchant webhook primitives."""

from app.infrastructure.webhook.signer import sign_webhook

__all__ = ["sign_webhook"]
