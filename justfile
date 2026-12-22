compile-requirements:
    uv pip compile --python=3.12 requirements.in -o requirements.txt
    uv pip compile --python=3.12 insurance_streamlit/requirements.in -o insurance_streamlit/requirements.txt
