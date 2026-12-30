# Sales Medallion Pipeline

Turns messy sales files into verified numbers, in four steps: raw → bronze → silver → gold → serving. Read `README.md` for the overview, and `docs/technical-notes.md` for the design decisions and the repository layout.

## Commands
| To | Run |
|---|---|
| start Airflow (http://localhost:8080) and PostgreSQL | `docker compose up -d --build` |
| run the tests | `make test` |
| run the whole pipeline without Airflow | `make pipeline` |
| run one job | `make run JOB=raw_to_bronze ENTITY=orders` |
| stop | `make down` |

Copy `.env.example` to `.env` first. Its credentials are for local demo use only.

## Rules
- **One DAG per step,** each one starting the next. Do not merge them: a step must be able to run again on its own.
- **Bronze is a faithful copy.** Corrections only happen from silver on.
- **Nothing is dropped silently:** bad files and rows are set aside with a written reason.
- **Publication only happens if the totals match,** and users move to the new version in a single switch.
- The format of the files is agreed in `contracts/`. Change the contract, the code and the tests together.
- The problems planted in the sample data are listed in `docs/data-issues.md`; keep it in step with `scripts/generate_raw_data.py`.

## Documentation
- `README.md` is for visitors: plain language, results first. Update it when behaviour, commands or numbers change.
- `CHANGELOG.md` records what changed for whoever uses the project.
- Working notes stay in `_trabalho/`, which is not versioned.
- This repository is public: no personal data, keys or private notes in files or commit messages.
