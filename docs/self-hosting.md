# Self-hosting from the public GitHub source

[Back to overview](../README.md)

The server, Designer and web client are in `NodaLogicDesigner/`. This guide runs the public Python source directly. The separately distributed Docker source archive has its own entry point and setup instructions; do not combine the two installation methods.

## Install

Use Python 3.11 and Git. Clone the repository and create an isolated environment:

```bash
git clone https://github.com/dvdocumentation/nodalogic.git
cd nodalogic/NodaLogicDesigner
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

On Windows (PowerShell):

```powershell
git clone https://github.com/dvdocumentation/nodalogic.git
cd nodalogic\NodaLogicDesigner
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

## Configure and create the administrator

In the same terminal, set the installation environment. Keep these values for subsequent starts, including the same session secret:

Linux / macOS:

```bash
export NODA_SELF_HOSTED=1
export NODA_ADMIN_EMAIL=admin@example.org
export NODA_PUBLIC_URL=http://127.0.0.1:5000
export NODA_FLASK_SECRET=$(python -c 'import secrets; print(secrets.token_urlsafe(48))')
python -m self_hosted.vendor_assets
python -m flask --app app create-admin
```

Windows (PowerShell):

```powershell
$env:NODA_SELF_HOSTED = "1"
$env:NODA_ADMIN_EMAIL = "admin@example.org"
$env:NODA_PUBLIC_URL = "http://127.0.0.1:5000"
$env:NODA_FLASK_SECRET = python -c "import secrets; print(secrets.token_urlsafe(48))"
python -m self_hosted.vendor_assets
python -m flask --app app create-admin
```

Use your administrator email instead of `admin@example.org`. The command prompts twice for a password of at least 12 characters. Password input is hidden, and the command stores its hash in the local database. Running it again leaves an existing account's password and permissions unchanged. Keep using the same `NODA_ADMIN_EMAIL` when restarting this installation.

`NODA_SELF_HOSTED=1` disables public web/API registration. Create the first account with `create-admin`, then sign in normally. This setup command does not require the separate Docker bootstrap or commercial modules. The vendor-assets command needs internet access during setup and saves the versioned browser dependencies locally for self-hosted pages.

## Run

With the environment above still set, run:

```bash
python app.py
```

Open [http://127.0.0.1:5000](http://127.0.0.1:5000/) and sign in with `NODA_ADMIN_EMAIL` and your chosen password. The built-in server binds to `0.0.0.0:5000` for LAN access; set `NODA_PUBLIC_URL` to the address used by your clients. For persistent operation, supply the same environment through your service manager and put a TLS reverse proxy in front of the server.

The installation stores metadata in `instance/`, application data in `node_storage/`, handler files in `Handlers/`, user files in `UserFiles/`, and background job state in `tasks.db`. Stop the process before backing these up. Preserve these paths and your private environment settings when updating the source.

## Load a configuration

Import a `.nod` file from [Samples](../Samples/) or create a configuration in Designer. Set its server addresses and, if used, Room aliases and exchange channels for your installation. Add it to the web client or Android through its configuration repository or QR code.

The public source does not bundle commercial modules or proprietary assistant skills. `/api/ai/skills` returns a valid empty catalog. The optional provider-control template is an empty compatibility fragment. AI providers, SMTP, S3 and push integrations require their own configuration when used; they are not required to create the administrator and sign in.

## Verify the public distribution

```bash
python -m unittest discover -s tests -p 'test_public_distribution.py' -v
```

The smoke suite uses a temporary copy and a fresh database. It checks startup, administrator creation and repeat execution, login, closed registration, model catalog, page rendering, dataset/method editing and template dependencies. GitHub Actions runs it on pushes and pull requests.
