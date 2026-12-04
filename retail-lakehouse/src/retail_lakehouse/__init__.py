"""Retail Lakehouse — reusable, testable code shared by the notebooks.

Notebooks stay thin (orchestration + Delta writes); the logic that deserves
unit tests lives here:

- config        : catalog / schema / volume names, batch handling
- sample_data   : deterministic source-system simulator (3 batches)
- transforms    : Silver cleansing, validation, dedup, quarantine split
- quality       : reusable validation framework + audit logging
"""

__version__ = "1.0.0"
