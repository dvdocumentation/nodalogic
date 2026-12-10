# NodaLogic

[English](README.md) · [Русский](README.ru.md) · [GPL-3.0](LICENSE) · [Website](https://nmaker.pw/) · [Docs](https://nodatxt.readthedocs.io/en/latest/) · [Samples](Samples/) · [Telegram (RU)](https://t.me/nodalogic_dev)

**Custom business software. Common architecture.**

NodaLogic is a free, self-hosted platform for business applications: inventory, warehouse management, manufacturing and more. It combines structured business objects, reusable computation engines, a web client and an offline-first Android runtime.

AI makes writing code easier. NodaLogic makes individually generated applications easier to understand, maintain and evolve.

**Free platform. Your infrastructure. Your software.**

**Enterprise application development:** ERP, WMS, manufacturing and custom business systems. [ERP architecture and current development](https://nmaker.pw/en/erp/?utm_source=github&utm_medium=repository&utm_campaign=discovery) · [Platform technical profile](https://nmaker.pw/en/platform/?utm_source=github&utm_medium=repository&utm_campaign=discovery).

## Quick Start

<table>
<tr>
<td width="50%" valign="top">
<img src="docs/assets/readme/terminal.svg" width="32" alt=""><br>
<strong>Run NodaLogic</strong><br>
Start a real business application on your own computer. No cloud account or AI key required.<br><br>
<a href="#run-nodalogic">Run with Docker →</a>
</td>
<td width="50%" valign="top">
<img src="docs/assets/readme/bot.svg" width="32" alt=""><br>
<strong>Build with your AI agent</strong><br>
Use Codex, Claude Code or another coding agent to create and maintain your own applications.<br><br>
<a href="#build-with-your-ai-agent">Start building →</a>
</td>
</tr>
</table>

Prefer a browser? [Install your own Trade Demo](https://nmaker.pw/demo-products?lang=en&product=b3d59d1c-ccca-4460-92d2-9801d13ede4a) or [try WMS](https://nmaker.pw/demo-products?lang=en&product=c928cade-6a10-463a-8320-9245f9f48c4e) with a free account. Each installation creates a personal instance.

![Business application model and reusable mechanisms](docs/assets/readme/architecture-en.svg)

### Run NodaLogic

[Download the self-hosted source package **1.0.60**](https://nmaker.pw/public-assets/nodalogic-self-hosted-source-1.0.60.zip), extract it and open a terminal in the folder containing `compose.yaml`. Use Docker Engine 28+ with Compose, or Docker Desktop with Linux containers.

```sh
docker compose up -d --build --wait
docker compose exec -T nodalogic cat /data/initial-password
```

Open [http://127.0.0.1:5000/](http://127.0.0.1:5000/) and sign in as `admin@nodalogic.local` with the generated password. Select **Open Web client** to work with the preloaded Trade Demo, or **Open Designer** to inspect and edit its classes, forms and handlers.

Data persists in the `data` volume. See the guide in the archive for backup, upgrades and ports, or use the [manual Python setup](docs/self-hosting.md).

### Build with your AI agent

Start with the local platform or an editable online demo. Give your agent the repository, [LLM.txt](LLM.txt), [documentation](https://nodatxt.readthedocs.io/en/latest/) and [samples](Samples/).

For a first experiment, try this prompt:

```text
Read LLM.txt and the relevant NodaLogic samples first.
Build a small inventory application with products, warehouses,
receipts, issues and a stock balance report.
Use the platform's Quant Ledger for movements and balances.
Follow the existing configuration and handler conventions.
Prepare a .nod configuration and a reproducible test:
receive 10 units, issue 3, and verify that 7 remain.
Document how to import and test it in Designer and the web client.
```

Review and import the `.nod` in a development instance, then run the test. To extend an existing app, give the agent its exported `.nod` and a specific change; verify the new and previous workflows. This path requires neither N-Reactor nor MCP Pro.

[First application](Samples/Quick%20start.nod) · [Quant Ledger example](Samples/quant_ledger_demo.nod) · [All samples](Samples/)

## Rethinking business software in the AI era

<img src="docs/assets/readme/layers.svg" width="26" alt=""> **Common architecture, not generation chaos.** Different applications share a structure that people and agents can understand and maintain. [Architecture](#architecture).

<img src="docs/assets/readme/cpu.svg" width="26" alt=""> **Reusable engines, not reinvented algorithms.** Application logic describes the business; specialized mechanisms handle recurring calculations. [Computation engines](#computation-engines).

<img src="docs/assets/readme/factory.svg" width="26" alt=""> **Generated products, not one-size-fits-all software.** Standardize how software is produced, not what each product does. [Generated products](#generated-products).

<img src="docs/assets/readme/refresh.svg" width="26" alt=""> **AI across the entire application lifecycle.** Design, development, operations, diagnosis and continuous evolution. [AI ecosystem](#ai-across-the-application-lifecycle).

## Architecture

A node combines data, links and class-defined behavior. A portable `.nod` configuration describes classes, events, methods, UI layouts and Python handlers. The server runs shared business logic; Android executes local handlers on local data, including offline operations. The application defines how to synchronize.

[Node model diagram](static_readme/overview/diagram_node.svg) · [Local and server nodes](Samples/Working%20with%20nodes%20locally%20and%20in%20the%20cloud.nod) · [Synchronization (RU)](https://nodalogic-txt-ru.readthedocs.io/ru/latest/sync.html)

## Applications

### Warehouse management (WMS)

A WMS orchestrates physical work. Strategy handlers generate receiving, putaway, picking and replenishment tasks using warehouse topology and inventory by bin and lot. Android terminals execute the tasks offline and synchronize the results.

<table><tr><td width="48%"><img src="docs/assets/readme/wms-fefo-en.png" alt="Illustrative FEFO picking strategy" width="420"></td><td width="52%"><img src="docs/assets/readme/wms-04.png" alt="Actual Android WMS screens in Russian" width="420"></td></tr></table>

*Illustrative picking route and actual Android WMS screens (Russian UI).* The reference WMS demo is **runtime only**.

[Try WMS](https://nmaker.pw/demo-products?lang=en&product=c928cade-6a10-463a-8320-9245f9f48c4e) · [Watch the WMS demonstration](https://www.youtube.com/watch?v=fUKesWpoGHM)

### Purchasing, sales and inventory (Trade Demo)

An editable learning application: procurement, sales, reservations, FIFO batch costing, reports and mobile receiving/shipping. Inspect its logic and use it as a starting point.

For a new online instance, open **Service → Initial Data Setup → Create / restore demo data**. The Docker package already includes populated Trade Demo data.

[Install Trade Demo](https://nmaker.pw/demo-products?lang=en&product=b3d59d1c-ccca-4460-92d2-9801d13ede4a) · [Walkthrough with screenshots](https://nmaker.pw/articles/en/trade-demo/)

### ERP (in development)

A larger application exploring how inventory, production, budgeting, costing and planning mechanisms work together. Not yet a finished public ERP release.

## Computation engines

Application handlers define business rules; reusable engines execute the calculations.

- **Quant Ledger (QL)** — balances and turnovers across analytical dimensions; inventory, cash, reservations and batch accounting. [API](NodaLogicDesigner/quant_ledger/api.py) · [Example](Samples/quant_ledger_demo.nod).
- **Reactive Dependencies** — spreadsheet-like formulas over node data, engine results and other reactive fields; a change can propagate across related budgets. [Runtime](NodaLogicDesigner/reactive.py) · [Adapters](NodaLogicDesigner/reactive_adapters.py).
- **CostGraph** — graph-based cost allocation and traceable cost origins.
- **Transactions** — an alternative, node-level transaction-chain model for operational state and autonomous scenarios.
- **Resource Specifications & Planning** — graphical operation/resource specifications and dedicated planning mechanisms for larger workloads.

![QL and CostGraph: alternative and combined costing models](docs/assets/readme/cost-models-en.png)

Trade Demo uses QL for batch costing. ERP can combine QL and CostGraph, or use graph-based costing. Public reproducible examples for CostGraph, Transactions and Planning are not yet included in this repository.

## Generated products

**Don't choose your software by its features. Define what it should do.**

N-Reactor is an optional paid service for individual products, based on domain methodology, reference implementations and patterns. The process includes requirements, architecture approval, generation, checks, runtime tests, repair and user acceptance. The result is a portable `.nod`, independent of the service in everyday operation. WMS is the current reference product.

[How generated products work](https://nmaker.pw/en/generated-products/) · [Original article (RU)](https://infostart.ru/1c/articles/2783946/)

## AI across the application lifecycle

![N-Reactor, MCP Pro, nGenie and runtime MCP across the application lifecycle](docs/assets/readme/ai-lifecycle-en.png)

| Tool | Purpose |
| --- | --- |
| **N-Reactor** | Methodology-driven production of individual solutions. |
| **MCP Pro** | Agent-assisted development and maintenance; investigate both business data and application logic. |
| **nGenie** | In-app assistant for data, documents, reports and context-aware actions; extensible skills and handler integration. |
| **Runtime MCP** | External AI clients operate an application through permitted data and business methods. |

Use your own agent or the platform’s AI tools. MCP Pro is an optional paid development service that can be used when development or changes are needed; runtime MCP access depends on configured permissions. [MCP guide (RU)](https://nodalogic-txt-ru.readthedocs.io/ru/latest/mcp.html).

## License and resources

The code in this repository is licensed under [GPL-3.0](LICENSE). The Android app is distributed separately: [Google Play](https://play.google.com/store/apps/details?id=com.dv.noda) · [RuStore](https://www.rustore.ru/catalog/app/com.dv.noda). N-Reactor and external model services have separate terms. Self-hosting does not require the paid services; infrastructure and third-party AI usage may have their own costs.

[Documentation](https://nodatxt.readthedocs.io/en/latest/) · [Self-hosting](docs/self-hosting.md) · [Samples](Samples/) · [GitHub issues](https://github.com/dvdocumentation/nodalogic/issues) · [Telegram community (RU)](https://t.me/nodalogic_dev) · [Website](https://nmaker.pw/)
