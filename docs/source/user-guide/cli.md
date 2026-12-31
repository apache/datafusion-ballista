<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Ballista Command-line Interface

The Ballista CLI allows SQL queries to be executed against a Ballista cluster, or in standalone mode in a single
process.

Use Cargo to install:

```bash
cargo install ballista-cli
```

## Usage

```
Command Line Client for Ballista distributed query engine.

Usage: ballista-cli [OPTIONS]

Options:
  -p, --data-path <DATA_PATH>    Path to your data, default to current directory
  -c, --batch-size <BATCH_SIZE>  The batch size of each query, or use Ballista default
      --vcores <VCORES>          Virtual cores for the local Ballista executor. Default: all available physical cores.
  -f, --file [<FILE>...]         Execute commands from file(s), then exit
  -r, --rc [<RC>...]             Run the provided files on startup instead of ~/.ballistarc
      --format <FORMAT>          [default: table] [possible values: csv, tsv, table, json, nd-json, automatic]
      --host <HOST>              Ballista scheduler host
      --port <PORT>              Ballista scheduler port
  -q, --quiet                    Reduce printing other than the results and work quietly
      --color                    Enables console syntax highlighting
      --tui                      Enables terminal user interface
  -h, --help                     Print help
  -V, --version                  Print version
```

## Example

Create a CSV file to query.

```bash
$ echo "1,2" > data.csv
```

## Run Ballista CLI in Distributed Mode

The CLI can connect to a Ballista scheduler for query execution.

```bash
ballista-cli --host localhost --port 50050
```

## Run Ballista CLI in Standalone Mode

It is also possible to run the CLI in standalone mode, where it will create a scheduler and executor in-process.

```bash
$ ballista-cli

Ballista CLI v54.0.0

> CREATE EXTERNAL TABLE foo (a INT, b INT) STORED AS CSV LOCATION 'data.csv';
0 rows in set. Query took 0.001 seconds.

> SELECT * FROM foo;
+---+---+
| a | b |
+---+---+
| 1 | 2 |
+---+---+
1 row in set. Query took 0.017 seconds.
```

## Cli commands

Available commands inside Ballista CLI are:

- Quit

```bash
> \q
```

- Help

```bash
> \?
```

- ListTables

```bash
> \d
```

- DescribeTable

```bash
> \d table_name
```

- QuietMode

```
> \quiet [true|false]
```

- list function

```bash
> \h
```

- Search and describe function

```bash
> \h function_table
```

- Set table output format

```bash
> \pset format json
```

- Open the terminal user interface

```bash
> \tui
```

## Terminal User Interface (TUI)

When Ballista CLI is built with the `tui` feature, you can launch an interactive terminal user interface
that provides a visual overview of the Ballista cluster.

### Launching the TUI

There are two ways to start the TUI:

1. Directly via command-line flag:

```bash
ballista-cli --tui
```

2. From within the Ballista CLI interactive shell:

```bash
ballista-cli
> \tui
```

### TUI Features

The TUI provides the following views:

- **Executors**: Lists all registered executors with their host, port, vcores, memory usage, and last seen time.
  Supports sorting by any column.
- **Executor details**: Select an executor and press `Enter` to show extra details about it.
- **Jobs**: Displays active and completed jobs with their status, start time, and duration. Supports sorting, job
  search (`/`), and shows job details on selection.
- **Job Stages**: When viewing a job, press `Enter` to see its execution stages with input/output rows, elapsed compute,
  and task percentiles.
- **Stage Tasks & Plan**: Within the Job Stages view, press `Enter` to see individual task details or `p` to view the
  stage execution plan.
- **Job Plans**: For completed jobs, press `p` to view the Stage, Physical, or Logical query plans.
- **Job Stages Graph**: Press `g` to visualize the job's stage execution graph.
- **Metrics**: Fetches and displays Prometheus metrics from the scheduler, including query execution statistics.
- **Scheduler Info**: Shows the current scheduler state and configuration.

### TUI Screenshots

![TUI Jobs table](./screenshots/tui-jobs-table.png)
![TUI Jobs Stages popup](./screenshots/tui-job-stages-popup.png)
![TUI Jobs Stage Tasks popup](./screenshots/tui-job-stage-tasks-popup.png)
![TUI Jobs Stage Plan popup](./screenshots/tui-job-plans-stage-popup.png)
![TUI Jobs Plan Graph popup](./screenshots/tui-job-plan-graph-popup.png)

![TUI Executors table](./screenshots/tui-executors-table.png)
![TUI Executor Details popup](./screenshots/tui-executor-details.png)

![TUI Metrics table](./screenshots/tui-metrics-table.png)

![TUI Scheduler Info popup](./screenshots/tui-scheduler-info-popup.png)
![TUI Help popup](./screenshots/tui-help-popup.png)

### TUI Navigation

#### Global Keybindings

| Key         | Action                                  |
| ----------- | --------------------------------------- |
| `j`         | Switch to Jobs view                     |
| `e`         | Switch to Executors view                |
| `m`         | Switch to Metrics view                  |
| `i`         | Show Scheduler Info popup               |
| `?` / `h`   | Show help overlay with all key bindings |
| `q` / `Esc` | Quit the TUI                            |

#### Jobs View Keybindings

| Key                   | Action                                                                                      |
| --------------------- | ------------------------------------------------------------------------------------------- |
| `↑` / `↓`             | Navigate rows in the jobs table                                                             |
| `1` / `2` / `3` / ... | Sort by first/second/third/... column (press again to reverse, third press removes sorting) |
| `/`                   | Search jobs                                                                                 |
| `Enter`               | Open Job Stages popup for the selected job                                                  |
| `g`                   | View job stages graph (DOT visualization) for completed jobs                                |
| `c`                   | Cancel the selected job (if cancelable)                                                     |
| `p`                   | View job plans (Stage / Physical / Logical) for completed jobs                              |

#### Job Stages Popup Keybindings

| Key       | Action                                     |
| --------- | ------------------------------------------ |
| `↑` / `↓` | Navigate stages                            |
| `Enter`   | View tasks for the selected stage          |
| `p`       | View execution plan for the selected stage |
| `Esc`     | Close popup                                |

#### Stage Plan Popup Keybindings

| Key       | Action                     |
| --------- | -------------------------- |
| `↑` / `↓` | Scroll up/down             |
| `←` / `→` | Scroll left/right          |
| `Esc`     | Return to Job Stages popup |

#### Stage Tasks Popup Keybindings

| Key   | Action                     |
| ----- | -------------------------- |
| `Esc` | Return to Job Stages popup |

#### Job Stages Graph Popup Keybindings

| Key       | Action         |
| --------- | -------------- |
| `↑` / `↓` | Scroll up/down |
| `Esc`     | Close popup    |

#### Job Plans Popup Keybindings

| Key       | Action             |
| --------- | ------------------ |
| `s`       | Show Stage plan    |
| `p`       | Show Physical plan |
| `l`       | Show Logical plan  |
| `↑` / `↓` | Scroll up/down     |
| `←` / `→` | Scroll left/right  |
| `Esc`     | Close popup        |

#### Executors View Keybindings

| Key                   | Action                                       |
| --------------------- | -------------------------------------------- |
| `Enter`               | Show extra details for the selected executor |
| `1` / `2` / `3` / ... | Sort by first/second/third/... column        |

#### Executor Details Popup Keybindings

| Key       | Action         |
| --------- | -------------- |
| `↑` / `↓` | Scroll up/down |
| `Esc`     | Close popup    |

#### Metrics View Keybindings

| Key | Action         |
| --- | -------------- |
| `/` | Search metrics |

### TUI Configuration

The TUI reads its configuration from a YAML file located at the platform-specific config directory:

| Platform | Example Path                                      |
| -------- | ------------------------------------------------- |
| Linux    | `~/.config/ballista/tui.yaml`                     |
| macOS    | `~/Library/Application Support/ballista/tui.yaml` |
| Windows  | `%LOCALAPPDATA%\ballista\tui.yaml`                |

Create the file manually if it does not exist. The following settings are available:

```yaml
data_reload_interval_ms: 2000
repaint_interval_ms: 50

scheduler:
  url: "http://localhost:50080"

http:
  timeout: 2000

theme:
  name: "dark"
  overrides:
    table_header:
      fg: "DarkBlue"
      bg: "White"
      add_modifier: "UNDERLINED|ITALIC"
    status_running:
      fg: "#ff00aa"
      bg: "108"
```

- `data_reload_interval_ms`: How often the TUI refreshes data from the scheduler (milliseconds).
- `repaint_interval_ms`: How often the TUI repaints the screen (milliseconds).
- `scheduler.url`: The address of the scheduler's [REST API](./scheduler.md#rest-api).
- `http.timeout`: HTTP request timeout in milliseconds.
- `theme.name`: The name of the base theme. Possible values: `dark` and `light`
- `theme.overrides`: An object that allows to override the style of the theme
  properties. The complete list of the properties could be
  found [here](https://github.com/apache/datafusion-ballista/blob/main/ballista-cli/src/tui/infrastructure/theme.rs).
  The supported values for [colors](https://docs.rs/ratatui/latest/ratatui/prelude/enum.Color.html) are: 1) named (
  e.g. "White"); 2) RGB (e.g. "#rrggbb"); 3) Indexed (e.g. "108")

Environment variables prefixed with `BALLISTA__` also override these values. For example:

```bash
BALLISTA__SCHEDULER__URL=http://localhost:50081 ballista-cli --tui
```

Double underscores (`__`) are used to denote nesting in the configuration structure. In the above example, `BALLISTA__SCHEDULER__URL` overrides the `scheduler.url` setting in the YAML configuration.

The TUI connects to the scheduler via HTTP and refreshes the data automatically every `data_reload_interval_ms` milliseconds.

## Web Terminal User Interface (Web TUI)

Ballista also provides a browser-based version of the TUI, compiled to WebAssembly, that allows cluster monitoring directly from a web browser.

### Using the hosted Web TUI

When the scheduler's [REST API](./scheduler.md#rest-api) is available, open its root URL in a browser. For a scheduler using the default port:

```text
http://localhost:50080
```

The scheduler redirects the browser to the hosted Web TUI and passes the scheduler URL so that the Web TUI can connect to it.

The Scheduler provides additional configuration options for the Web TUI redirect and CORS settings. See the [Scheduler documentation](./scheduler.md#web-tui-configuration) for details.

### Running the Web TUI locally

For local development, install the WebAssembly target and [Trunk](https://trunk-rs.github.io/trunk/), then start the application from the `ballista-cli` directory:

```bash
rustup target add wasm32-unknown-unknown
cargo install trunk
cd ballista-cli
trunk serve --no-default-features --features web
```

Then open `http://localhost:8080` in a browser.

### Web TUI Screenshots

The following screenshots show the Web TUI running in a browser.

#### Main View

![Web TUI main view](./screenshots/tui-web-main.png)

#### Help

![Web TUI help view](./screenshots/tui-web-help.png)

#### Search

![Web TUI search view](./screenshots/tui-web-search.png)
