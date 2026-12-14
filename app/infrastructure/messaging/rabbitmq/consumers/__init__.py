"""Broker consumers.

Payment processing and webhook dispatch subscribe here. They run in worker
processes, not inside the API process.
"""
