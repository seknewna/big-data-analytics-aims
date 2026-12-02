# Before day 1

Every session is hands-on: you will type and run code in every class. Please do the steps below **during the week before the course**, so day 1 is about big data, not installation.

## Checklist for students

- [ ] **A laptop** with at least 8 GB of memory and 15 GB of free disk space, and a charger. (No suitable laptop? You can do every lab in Google Colab; see below.)
- [ ] **A GitHub account.** Create one at [github.com](https://github.com/) if you do not have one.
- [ ] **Your tools,** following [Setting up your computer](setup.md): Python with the course packages, Java 17 or 21, and VS Code (with the Python and Jupyter extensions) or JupyterLab.
- [ ] **The course repository on your laptop:**
  ```bash
  git clone https://github.com/seknewna/big-data-analytics-aims.git
  cd big-data-analytics-aims
  ```
- [ ] **The setup check passes:**
  ```bash
  python labs/check_setup.py
  ```
  Every line should say `OK`. If something says `FAIL`, follow the hint printed under it, or bring a screenshot to the setup clinic.
- [ ] **The lab data.** Either copy the folder your instructor shares (see "Lab data" below), or run `python labs/download_data.py` on a good connection (about 1.5 GB).
- [ ] **Open the first notebook** `labs/notebooks/lab01_what_is_big_data.ipynb`, run the setup cell, and check that it prints the data folder.

!!! tip "Plan B: Google Colab"
    If your laptop setup is not ready by day 1, do not worry. Every notebook has an **Open in Colab** button. Click it, sign in with a Google account, and run the cells. Fix your laptop setup with a tutor in the evening.

## How the labs work

- Each chapter has a notebook in `labs/notebooks/`. In class, the instructor types the code live and you type along. Every few minutes there is a **✏️ Your turn** exercise for you to complete.
- **Work on a copy of each notebook.** In VS Code or Jupyter, use *File → Save As* and add `_mine` to the name, for example `lab01_what_is_big_data_mine.ipynb`. Your copies are ignored by Git, so `git pull` never clashes with your work.
- **Every morning, get the latest updates:**
  ```bash
  git pull
  ```
- We often work **in pairs:** one person types, the other checks and suggests, and you swap at each exercise.

## Lab data

The labs share the same datasets: New York taxi trips, Wikipedia page views, CHIRPS rainfall, Rwanda's district boundaries and the Kinyarwanda Wikipedia. If 30 people download them at the same time in class, the internet connection stops working for everyone. So:

1. Copy the `bda-data` folder from the shared drive or USB stick your instructor provides.
2. Tell the notebooks where it is, by setting the `BDA_DATA` environment variable:

=== "Linux, macOS, WSL"
    ```bash
    # add this line to ~/.bashrc or ~/.zshrc so it is set every time
    export BDA_DATA="$HOME/bda-data"
    ```

=== "Windows (PowerShell)"
    ```powershell
    setx BDA_DATA "C:\Users\<you>\bda-data"
    # then close and reopen VS Code
    ```

If `BDA_DATA` is not set, the notebooks use the `labs/data/` folder of the repository, and download any missing file there.

## Common problems

| Problem | What to do |
|---|---|
| `java` is not found, or Spark fails with a Java error | Install Java 17 or 21 (see [Setting up your computer](setup.md)). On Windows, use WSL2. |
| A warning that PySpark "does not yet fully support pandas >= 3.0" | It is only a warning; the labs work. To remove it, install `pandas<3`. |
| `ModuleNotFoundError: No module named 'bda'` | Open the notebook from inside the course repository, so the setup cell can find `labs/bda.py`. |
| The notebook cannot find the data and starts downloading | Check that `BDA_DATA` points to the folder that contains the `yellow_tripdata_*.parquet` files, then restart the notebook kernel. |
| VS Code asks which kernel to use | Choose the Python environment where you installed the course packages (for example `bda`). |

## Checklist for the instructor

**Two weeks before**

- [ ] Publish the course site and repository; check that the notebooks open in Colab from the chapter pages.
- [ ] Send students this page and the setup guide.
- [ ] Book a room and time for an optional **setup clinic** a few days before day 1.

**One week before**

- [ ] Download all lab data once: `python labs/download_data.py`.
- [ ] Copy the downloaded folder (`labs/data/`) to a shared drive and a few USB sticks, and name the copy `bda-data`.
- [ ] Run each instructor notebook from top to bottom on the real data, on the classroom network.
- [ ] Ask students to send a screenshot of `python labs/check_setup.py`; follow up with those who fail.

**Day 1**

- [ ] Arrive early and test the projector with VS Code at a large font size (at least 18 pt).
- [ ] Have the Colab links ready for students whose setup still fails.
- [ ] Check that the Wi-Fi can handle Lab 4 (day 4), which needs live websites.
