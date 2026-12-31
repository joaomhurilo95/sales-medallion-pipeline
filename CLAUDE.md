# Sales Medallion Pipeline

## Goal
Show a current, safe and well managed data pipeline: files that break the agreement are stopped, and nothing is published before the totals match.

## Know before changing
- Inside the containers the repository is `/opt/project`, and Python looks for the code in `/opt/project/app`.
- `docker-compose.yml`, `Makefile` and `pytest.ini` stay in the root, so the commands are short.
- Copy `.env.example` to `.env` first. Its credentials are for local demo use only.

## Rules
- **One DAG per step,** each one starting the next. Do not merge them: a step must be able to run again on its own.
- **Bronze is a faithful copy.** Corrections only happen from silver on.
- **Nothing is dropped silently:** bad files and rows are set aside with a written reason.
- **Publication only happens if the totals match,** and users move to the new version in a single switch.
- The format of the files is agreed in `app/contracts/`. Change the contract, the code and the tests together.
- The problems planted in the sample data are listed in `docs/data-issues.md`; keep it in step with `app/scripts/generate_raw_data.py`.
- This repository is public: no personal data, keys or private notes in files or commit messages.

## Commands
| To | Run |
|---|---|
| start Airflow (http://localhost:8080) and PostgreSQL | `docker compose up -d --build` |
| run the tests | `make test` |
| run the whole pipeline without Airflow | `make pipeline` |
| run one job | `make run JOB=raw_to_bronze ENTITY=orders` |
| stop | `make down` |

## Documents
| File | What it has |
|---|---|
| `README.md` | What the project is and has today. Written for visitors: plain language, results first. Update it when behaviour, commands or numbers change |
| `docs/technical-notes.md` | Design decisions and repository layout. Read before changing the structure |
| `docs/data-issues.md` | Problems planted in the sample data. Read before changing the cleaning |
| `docs/step-by-step.md` | The same orders, from the original file to the final table |
| `docs/media/` | Images and video of the README |
