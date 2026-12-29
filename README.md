# ClearPipe ETL

**Batch ETL that refuses to publish wrong numbers. One executable file, nothing else to install. Pipelines you can read.**

**What it can do, in 90 seconds.** The films have a voice; GitHub starts them muted.

https://github.com/user-attachments/assets/e0f8d859-e28d-41eb-a25f-773f1888f1e4

**Download version 0.1.0** · free, Apache-2.0, no sign-up

| System | Download | SHA-256 |
| --- | --- | --- |
| **macOS**, Apple silicon | [clearpipe-etl-0.1.0-macos-arm64.zip](https://github.com/PhilipMok-cc/clearpipe-etl/releases/download/v0.1.0/clearpipe-etl-0.1.0-macos-arm64.zip) | `ea703aaf8cbc0a4832348497921c3a4b0d7e951b0e31fd283730b5b3be6aea68` |
| **Windows** 10 and 11, 64-bit | [clearpipe-etl-0.1.0-windows-x64.zip](https://github.com/PhilipMok-cc/clearpipe-etl/releases/download/v0.1.0/clearpipe-etl-0.1.0-windows-x64.zip) | `43d11eb38ef309af1a0627ab1c90c2aadbb2e23a1bbc925be9194c8d36ba055f` |
| **Linux** servers, x64, glibc 2.28 or newer | [clearpipe-etl-0.1.0-linux-x64.tar.gz](https://github.com/PhilipMok-cc/clearpipe-etl/releases/download/v0.1.0/clearpipe-etl-0.1.0-linux-x64.tar.gz) | `1705995b0516b5bd527043b6b1634e8f8697a789208216160c00b76b188b8abc` |

Linux means RHEL or AlmaLinux 8, Debian 10, Ubuntu 20.04, or newer; not ARM and not Alpine. [How to use it on a server](https://github.com/PhilipMok-cc/clearpipe-etl/blob/main/docs/LINUX.md). Intel Macs: [build it from the source](https://github.com/PhilipMok-cc/clearpipe-etl#build-it-yourself). The downloads are not signed; [how to open them](#the-first-time-you-open-it).

**More films:** [from a CSV to a report, 66 seconds](#try-it-in-three-minutes) · [a simulated bank's RWA report, 2 minutes](#a-simulated-banks-rwa-report). The files are also in [media](media).

This repository has the films and the examples. The program, its source and its guide are in **[clearpipe-etl](https://github.com/PhilipMok-cc/clearpipe-etl)**.

> **Early version.** The Windows version has been tried on one Windows computer, and the Linux version only in containers. See [Status](#status).

## Try it in three minutes

1. Download ClearPipe ETL, unpack it and open it. It opens in your browser.
2. Make [your first report](first-report/README.md) from a CSV: drop the file, add two steps, press Run. You write no code.
3. Break the file and run again. It stops, tells you which row is wrong, and keeps the last good report.

Your data stays on your machine. From a CSV to a report as a film, 66 seconds:

https://github.com/user-attachments/assets/08c249da-3394-4e39-8aee-4f45a0ce54dc

### The first time you open it

The program is not code-signed, so your computer asks before it runs it. Download only from the links above, and compare the SHA-256 if you want to be sure of the file: `shasum -a 256 FILE` on a Mac, `Get-FileHash FILE` in PowerShell, `sha256sum FILE` on Linux.

- **macOS** refuses the first time. Open **System Settings → Privacy & Security** and choose **Open Anyway**.
- **Windows** may say "Windows protected your PC". Choose **More info**, then **Run anyway**. A company computer may block unsigned programs altogether.
- **Linux** does not ask. Unpack it and run `./clearpipe ui`; [the guide for servers](https://github.com/PhilipMok-cc/clearpipe-etl/blob/main/docs/LINUX.md) shows how to open the pages from your own computer.

## What it does

![A pipeline as a picture and as text](media/features.jpg)

- **Text and picture, with the speed of Rust.** Let an AI write a pipeline as text, or write it yourself, and understand it as a picture: it is the same pipeline. A simulated credit RWA calculation for 10 million facilities takes 12.6 seconds on one Mac; [details below](#speed).
- **One executable file, about 150 MB.** Download it, open it, and start. The designer, the scheduler, the engine and the API server are all inside. No Java, no database and no server to set up. One exception: to connect to Db2, you add IBM's own client.
- **Diffs that mean something.** A pipeline is a text file, so a diff shows which steps were added, changed or removed. Every save is a version, and any version can be put back.
- **Drag and drop.** Pull in a step, draw a line to it, and look at the data on the way.
- **Your own tests keep it right.** Test a step with a few rows, and check totals on every run. If they do not agree, nothing is published.
- **Lineage and personal data, tracked for you.** The data dictionary follows each column back to the source file, through every new name on the way. Mark a personal column once, and it is followed through every step and masked when somebody looks at the data.
- **Turn your ETL into an API.** The rules that grade every loan for a report also answer another system that asks about one. Pipelines and services share the same rules.
- **State machines and waterfall allocation, without clumsy SQL.** Grade loans, score customers, and share out collateral or payments in a fixed order.

![The five grades of a loan as a state machine](media/fsm.png)

![The history shows in colour what a change did](media/history.png)

![The data dictionary follows a column of the report back to its files](media/dictionary.png)

It also does the daily work:

- **Reads the files you really get.** CSV, fixed-width, Big5, EBCDIC, JSON, XML, Excel and Parquet, with header and trailer checks.
- **Stops on bad data.** It names the row and the reason, and publishes nothing when totals differ.
- **Reruns any day.** Resume after a failure, backfill a period, or load a corrected file. Customer history (SCD2) is worked out again from that day on.
- **Schedules the work.** Holidays, month-ends, waiting for files, deadlines and alerts are in the same program.
- **Accounts and roles.** People who may only look see personal data masked.
- **Works with AI assistants.** Plain-text pipelines, a short [guide for models](https://github.com/PhilipMok-cc/clearpipe-etl/blob/main/AGENTS.md), and an MCP server that checks what they write.

## The examples

| Example | What it shows |
| --- | --- |
| [Your first report](first-report/README.md) | three minutes, no code: a CSV, a total for each country, and what happens to a bad row |
| [A simulated bank's RWA report](bank-rwa-report/README.md) | **simulates how a bank in Hong Kong produces the credit-risk figures of a regulatory report**: loans, customers, collateral and a ledger go in, an Excel report comes out. A file arrives with bad rows, the ledger does not agree, and a correction for last month turns up late |
| [Credit RWA for 10 million facilities](rwa-exercise/README.md) | the same kind of calculation at size, with the question, the data generator, a reference answer and the scoring |

### A simulated bank's RWA report

A film of 2 minutes, from the loan files to the figures of the report, and from one figure back to its loans. Generated data; not endorsed by the HKMA.

https://github.com/user-attachments/assets/0e9d10a8-c0ec-4e03-b80e-56517c7966ec

### Based on public rules

Banks must hold capital against the risk in their loans. These examples work out the risk side, the credit-risk RWA. They do not calculate the capital ratio (CAR) or fill in the whole return.

The two bank examples are based on Hong Kong's Banking (Capital) Rules (Cap. 155L), the return of capital adequacy ratio MA(BS)3, and the HKMA's guideline on the five grades of loans. **[REGULATIONS.md](REGULATIONS.md) names the rule behind each part, with links, and lists what is simplified, different or missing.**

They are a simulation. All data is generated. This is not a reporting tool, the output must not be used for real reporting, and the Hong Kong Monetary Authority (HKMA) has not reviewed or endorsed it and has no connection with it.

### On the command line

The examples were made for ClearPipe ETL **0.1.0**. Most of them can be followed in the browser. For the commands, `clearpipe` must be in the `PATH`:

- **macOS**, from the folder where the app is: `export PATH="$PWD/ClearPipe ETL.app/Contents/MacOS:$PATH"`
- **Windows**, in PowerShell, from the folder where the program is: `Copy-Item "ClearPipe ETL.exe" clearpipe.exe`, then `$env:PATH = "$PWD;$env:PATH"`

## Speed

Credit RWA for 10 million generated facilities in **12.6 seconds**, with at most 8.3 GB of memory: the median of three runs on one Mac (Apple M6 with 12 cores, 32 GB), 28 December 2026, from Parquet files to eight result files. All 24 checks against a separate reference answer passed.

We made the exercise ourselves, and ClearPipe was improved between its three attempts. It is one exercise on one machine; your data will give other figures. [Everything is here](rwa-exercise/README.md), so you can run it yourself.

## Status

Early, version 0.1.0. Nobody uses it in production yet, as far as we know. It is made and tested on macOS with Apple silicon; the Windows version is compiled on Linux and has been tried on one Windows computer. The Linux version has only been tried in containers of AlmaLinux 8 and Ubuntu 20.04, never on a real server. Much of the code was written with AI assistants. [What was tried and what was not](https://github.com/PhilipMok-cc/clearpipe-etl#status).

Problems with the program: [issues of clearpipe-etl](https://github.com/PhilipMok-cc/clearpipe-etl/issues).

## License

[Apache-2.0](LICENSE). Keep the [NOTICE](NOTICE) when you pass it on.

Names of other products belong to their owners. ClearPipe ETL is not connected with them.
