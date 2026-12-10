# rainforest

Start MongoDB on port 27018, then run these from this folder:

py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python cluster.py start
python prepare.py
python load.py
python queries.py
python patterns.py
streamlit run app.py
python cluster.py stop

prepare.py uses data/amazon-meta.txt.gz, or data/sample.txt
