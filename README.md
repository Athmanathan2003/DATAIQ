# DataIQ - AI Data Analytics Platform

Upload a CSV or Excel file and explore it in plain English. Everything runs on your computer.

## Files
```
DataIQ/
  main.py            the whole backend (one file)
  frontend/          index.html, styles.css, app.js
  sample_data/       buses.csv, retail_sales.csv to try
  tests/test_app.py  automatic tests (no AI needed)
  requirements.txt   Python packages
  run.sh             one-command start
```

## Run it (Ubuntu)
1. One time: install Ollama and a model
   ```
   curl -fsSL https://ollama.com/install.sh | sh
   ollama pull qwen2.5:3b
   ```
   (Better SQL, needs more memory: `ollama pull qwen2.5-coder:7b`, then start with
   `OLLAMA_MODEL=qwen2.5-coder:7b bash run.sh`.)
2. Start the app from this folder:
   ```
   bash run.sh
   ```
   The first run creates a `venv` and installs packages. The page is served by the same server.
3. Open **http://127.0.0.1:8001** (only one terminal is needed, plus Ollama if it is not already running).

Manual start: `python3 -m venv venv && source venv/bin/activate && pip install -r requirements.txt && python3 -m uvicorn main:app --port 8001`

After you edit `main.py`: press `Ctrl+C` and start again (`fuser -k 8001/tcp` frees a busy port).

## What is new in this version
- **Understands related words.** "sale", "revenue", "amount" and "total" all find the same column. Misspelled values
  ("Bangaluru") find the real value ("Bangalore"). "6pm" becomes `18:00`, "first month" and "January" become date filters.
  Add your own words in `SYNONYM_GROUPS` and `VALUE_ALIASES` in `main.py`.
- **Self-correcting SQL.** Wrong table or column names are fixed by code; if the query still fails or returns nothing,
  the AI is shown the error and tries again (up to 3 times).
- **Chart agent (AG-UI style).** `POST /agui/dashboard` streams events (RUN_STARTED, STEP_STARTED, TEXT_MESSAGE_CONTENT,
  CUSTOM chart, RUN_FINISHED) to the page. The AI only chooses columns; the agent decides the chart type from the data
  (date -> line, few groups -> pie, categories -> bar, one number -> histogram, two numbers -> scatter) and says why.
  This follows the AG-UI event style but is a small built-in version, not the official AG-UI SDK.
- **Analyst that cannot invent numbers.** Totals, averages and top values are computed by code and given to the AI.
- Column names are cleaned on upload (`Total Amount` -> `total_amount`). Upload again after upgrading.
- Unquoted commas inside text no longer break the upload; those lines are repaired.

## Test
`python3 -m pytest -q`

## Troubleshooting
| Problem | Fix |
|---|---|
| "AI model is off" in the top right | Run `ollama serve` (or check `curl http://127.0.0.1:11434`) |
| "Model ... is not installed" | `ollama pull qwen2.5:3b` |
| Address already in use | `fuser -k 8001/tcp`, then start again |
| Slow first answer | Normal on a CPU: the model is loading, wait up to 90 seconds |
| Page opened from port 5500 | It still works: `app.js` talks to port 8001 |
