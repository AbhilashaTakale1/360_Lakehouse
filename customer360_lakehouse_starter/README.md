# Customer 360 Lakehouse starter

## Use case
Unify CRM, website events and support tickets into one governed customer profile.

## Run
Requires Python 3.10+, Java 11 or 17.
```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
python src/main.py
```

Writes Delta tables under `lakehouse/bronze`, `lakehouse/silver`, and `lakehouse/gold`.

## Matching limitations
This demo uses deterministic email matching, with phone as a fallback only. It does not fuzzy-merge by name. Production needs confidence-scored candidate matching, steward approval, survivorship rules, effective-dated history, consent enforcement, incremental MERGE/CDC, schema contracts, monitoring and security controls.
