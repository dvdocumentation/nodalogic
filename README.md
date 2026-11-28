# NodaLogic

[English](README.md) · [Русский](README.ru.md) · [GPL-3.0](LICENSE)

**Custom business software. Common architecture.**

NodaLogic is a free, self-hosted platform for building business applications in the AI era. It combines a structured application model, reusable computation engines, a web client and an offline-first Android runtime. AI agents can help build and operate applications through the platform's development and runtime tools.

**Free platform. Your infrastructure. Your software.**

[Quick Start](#quick-start) · [Try online](https://nmaker.pw/demo-products?lang=en) · [Documentation](https://nodatxt.readthedocs.io/en/latest/) · [Examples](Samples/) · [Community (Russian)](https://t.me/nodalogic_dev)

## Quick Start

1. Open [MCP Trade Demo (en)](https://nmaker.pw/demo-products?lang=en&product=b3d59d1c-ccca-4460-92d2-9801d13ede4a), sign in or create a free account, and install **MCP Trade Demo (en)**. Installation creates a personal instance and an editable copy in Designer.
2. Open the web client. In the demo, go to **Service → Initial Data Setup** and choose **Create / restore demo data** in your new instance. Open an order and inspect its status, stock availability and reservations. The [Trade Demo walkthrough](https://nmaker.pw/articles/en/trade-demo/) covers document posting, reports and the Android setup.
3. Open the same configuration in Designer to inspect the class definitions, forms and handlers, or export it as a `.nod` file.

### Run locally with Docker

[Download the self-hosted source package 1.0.60](https://nmaker.pw/public-assets/nodalogic-self-hosted-source-1.0.60.zip). Extract it and open a terminal in the directory with `compose.yaml`. Install Docker Engine 28+ with Compose on Linux, or Docker Desktop with Linux containers on Windows or macOS. Then run:

~~~sh
docker compose up -d --build --wait
docker compose exec -T nodalogic cat /data/initial-password
~~~

Open [http://127.0.0.1:5000/](http://127.0.0.1:5000/) and sign in as `admin@nodalogic.local` with the generated password. Choose **Open Web client** for the preloaded Trade Demo or **Open Designer** to edit and export its configuration. The `data` volume persists across container restarts. Basic use requires no nmaker.pw account or LLM key. For port changes, storage, backup and upgrades, see the guide included in the archive. The [manual Python setup](docs/self-hosting.md) also remains available.

## Rethinking business software in the AI era

| Principle | What it means in NodaLogic |
| --- | --- |
| [Common architecture](#architecture) | Tailored applications share a structured model that developers and AI agents can inspect and maintain. |
| [Reusable computation engines](#computation-mechanisms) | Application handlers define business rules. Dedicated mechanisms handle recurring calculations. |
| [Generated products](#generated-products) | A shared production process uses requirements, domain methods and reference solutions to build software for a specific business. |
| [AI across the application lifecycle](#ai-across-the-application-lifecycle) | AI can assist with design, implementation, daily operations, diagnosis and maintenance. |

The foundation is an open-source server, web client and Designer that you can host on your own infrastructure.

## Architecture

![One node model across the server, web, Android and AI tools](static_readme/overview/diagram_node.svg)

A node combines state, links and class-defined behavior. A configuration describes classes, methods, events, JSON-based UI layouts and handlers. Designer imports and exports configurations as `.nod` files. Inspect the [first application](Samples/Quick%20start.nod) or [local and server nodes example](Samples/Working%20with%20nodes%20locally%20and%20in%20the%20cloud.nod) to see how those pieces fit together.

The server runs shared business logic, stores data and exposes APIs. Web workplaces use server-side business handlers. Android can execute local handlers against local data, including warehouse scans and document entry while offline. Rooms, Contracts and Messaging support different exchange patterns. Each configuration defines what to synchronize and which operations need the server. See the [synchronization guide (Russian)](https://nodalogic-txt-ru.readthedocs.io/ru/latest/sync.html).

## Computation mechanisms

| Mechanism | Role and public starting point |
| --- | --- |
| Quant Ledger (QL) | Optional server ledger for balances, movements and accounting dimensions. Handlers define posting rules. See the [API](NodaLogicDesigner/quant_ledger/api.py) and [sample](Samples/quant_ledger_demo.nod). |
| Reactive Dependencies | Formulas over application data and dependent values. The repository includes the [reactive runtime](NodaLogicDesigner/reactive.py) and [adapters](NodaLogicDesigner/reactive_adapters.py). |
| CostGraph | Graph-based costing for tracing and allocating costs. Trade Demo demonstrates a simpler batch-costing model with QL. The public repository has no reproducible CostGraph example. |
| Transactions | An alternative way to model operations and their resulting state directly in nodes. No standalone Transactions walkthrough is published here. |
| Resource Specifications and Planning | A technology graph describes operations, resources and dependencies for planning. The public repository has no reproducible planning-engine example. |

## Applications

- **Reference Generated WMS** models bin-based warehouse operations. Strategies turn incoming documents into tasks, Android terminals record work offline, and the resulting operations feed inventory and reporting. The [WMS demo page](https://nmaker.pw/demo-products?lang=en&product=c928cade-6a10-463a-8320-9245f9f48c4e) labels it **Runtime only**.
- **Trade Demo** is an editable learning configuration for purchasing, sales, reservations, FIFO batch costing and mobile receiving and shipping. Start with its [walkthrough](https://nmaker.pw/articles/en/trade-demo/).
- **ERP** is in development and explores how the mechanisms work together in a larger business system.

## Generated products

A generated product starts with the requirements of one business. N-Reactor uses domain methodology, reference configurations and reusable patterns to produce and check a candidate. The result is an editable `.nod` configuration. The [platform site](https://nmaker.pw/en/generated-products/) explains the process.

## AI across the application lifecycle

| Tool | Role |
| --- | --- |
| N-Reactor | Optional hosted service that generates a tailored configuration and checks it against requirements. |
| MCP Pro | Development and support access for an agent working with configurations, handler sources and runtime context where MCP Pro is provided. |
| nGenie | In-app assistant for working with application data, domain actions and reports. |
| Runtime MCP | Connects external AI clients to a deployed configuration. The connection's permissions define the accessible data and operations. See the [MCP guide (Russian)](https://nodalogic-txt-ru.readthedocs.io/ru/latest/mcp.html). |

To build with your own agent, start with [LLM.txt](LLM.txt), the [platform documentation](https://nodatxt.readthedocs.io/en/latest/) and the smallest relevant [sample](Samples/). Give the agent an exported `.nod` configuration and a specific change to implement. Review the class and handler changes, then import the result into a development instance and exercise the affected workflow.

## License and resources

The code in this repository is distributed under [GPL-3.0](LICENSE). The Android app is distributed separately, including on [Google Play](https://play.google.com/store/apps/details?id=com.dv.noda) and [RuStore](https://www.rustore.ru/catalog/app/com.dv.noda). Hosted N-Reactor and external model services have separate terms.

[Platform website](https://nmaker.pw/) · [English documentation](https://nodatxt.readthedocs.io/en/latest/) · [Self-hosting](docs/self-hosting.md) · [GitHub issues](https://github.com/dvdocumentation/nodalogic/issues) · [Telegram community (Russian)](https://t.me/nodalogic_dev)
