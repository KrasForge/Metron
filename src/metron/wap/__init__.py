"""Write, audit, publish: the checks between a staged table and its readers.

``rows`` judges each row, ``hygiene`` looks for secrets and personal data, ``audit`` judges the table as a whole,
``receipts`` says what was found and signs it, ``diff`` compares two snapshots.
"""
