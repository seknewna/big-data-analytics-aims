# 13. Ethics, privacy and the law

!!! abstract "What you will learn"
    - The ethical risks at each stage of a big data project.
    - Why removing names does not make data anonymous.
    - Two ways to protect privacy: k-anonymity and differential privacy.
    - The main rules of Rwanda's personal data protection law, and related African frameworks.
    - How to check whether a model treats different groups fairly.

## 13.1 Why big data creates new ethical problems

Big data changes both the size and the kind of harm that data can do.

- **Combining data.** Phone locations, mobile money records and social media posts may each seem harmless. Put together, they can reveal where someone lives, works, prays and who they spend time with.
- **Guessing hidden facts.** Models can guess sensitive things that were never collected, such as health, ethnicity, income or sexual orientation.
- **Mistakes at scale.** A biased rule used by one loan officer harms a few people. The same rule in a system that scores one million applicants harms a million.
- **Unequal power.** Those who hold the data (governments, telecoms, platforms, often foreign companies) know much more than the people the data describes.
- **Who is missing.** In many African countries, data from smartphones and the internet under-represents rural, older, poorer and female populations. "Big" data is not the same as "complete" data.

## 13.2 Removing names is not enough

Many people believe that deleting names and ID numbers makes data anonymous. Research shows otherwise:

- Sweeney (2000) estimated that **87% of Americans** can be uniquely identified by just their ZIP code (postal code), gender and date of birth.
- de Montjoye and colleagues (2013) studied phone location data for 1.5 million people. **Four** places and times were enough to identify 95% of them uniquely.
- The same team (2015) found similar results for credit card purchases.

Details that do not identify anyone on their own, but do when combined, are called **quasi-identifiers**. Here is how to check how many people in a dataset are unique on a set of them:

```python
import pandas as pd

df = pd.read_parquet("survey.parquet")
qi = ["district", "sex", "age", "occupation"]      # the quasi-identifiers

group_sizes = df.groupby(qi).size()                # how many people share each combination
unique_people = (group_sizes == 1).sum()           # combinations that match exactly one person
print("Share of people who are unique:", unique_people / len(df))
```

**What the result means:** if this prints 0.30, then 30% of the people in the survey are the only person with their exact district, sex, age and occupation. Anyone who knows those four facts about a neighbour could find that neighbour's full record.

## 13.3 k-anonymity

A dataset is **k-anonymous** if every combination of quasi-identifiers is shared by **at least k people**. With k = 10, anyone looking for a person will find at least 10 matching records and cannot tell which one is theirs.

You achieve k-anonymity in two ways:

- **Generalisation:** make details less precise. Age 34 becomes "30 to 39"; a village becomes a district.
- **Suppression:** remove rare records or rare values.

```python
def k_anonymity(df, qi):
    """The size of the smallest group: that is the k of this dataset."""
    return df.groupby(qi, observed=True).size().min()

# Generalise age into bands
df["age_band"] = pd.cut(df.age, bins=[0, 18, 30, 45, 60, 120], right=False)

print(k_anonymity(df, ["district", "sex", "age"]))         # often 1: someone is unique
print(k_anonymity(df, ["province", "sex", "age_band"]))    # much larger: safer
```

**The price:** every generalisation removes detail. A study of 10-year-olds becomes impossible if ages are grouped from 0 to 18. There is always a balance between privacy and usefulness.

**Limits of k-anonymity:**

- If all 10 people in a group share the same sensitive value (for example, the same diagnosis), the attacker learns it anyway. Improved methods called *l-diversity* and *t-closeness* address this.
- It offers no guarantee against an attacker who has other data to combine with yours.

## 13.4 Differential privacy

**Differential privacy (DP)** takes a different approach. Instead of changing the data, it adds carefully chosen random noise to the **answers** we publish.

The guarantee, in words: **the published result is almost the same whether or not your record is in the data.** So nobody can learn much about you from it.

In mathematics: a method \(M\) is \(\varepsilon\)-differentially private if, for any two datasets \(D\) and \(D'\) that differ by one person, and any possible result \(S\):

\[
\Pr[M(D) \in S] \le e^{\varepsilon}\,\Pr[M(D') \in S]
\]

The number \(\varepsilon\) (epsilon) controls the balance. **Small \(\varepsilon\)** means strong privacy and more noise. **Large \(\varepsilon\)** means weaker privacy and more accurate answers.

### The Laplace mechanism

The most common method adds noise drawn from a Laplace distribution. The amount of noise depends on the **sensitivity** of the question: the most that one person can change the answer. For a count, one person changes it by at most 1, so the sensitivity is 1.

```python
import numpy as np

rng = np.random.default_rng(0)

def dp_count(true_count, epsilon):
    """Publish a count with differential privacy. Sensitivity of a count = 1."""
    return true_count + rng.laplace(0, 1 / epsilon)

def dp_mean(x, lower, upper, epsilon):
    """Publish a mean with differential privacy."""
    x = np.clip(x, lower, upper)        # cap extreme values, so one person cannot move the sum too much
    # Split the privacy budget in two: half for the sum, half for the count
    noisy_sum = x.sum() + rng.laplace(0, (upper - lower) / (epsilon / 2))
    noisy_count = len(x) + rng.laplace(0, 1 / (epsilon / 2))
    return noisy_sum / max(noisy_count, 1)

true = 1234
for eps in (0.01, 0.1, 1, 10):
    print(f"epsilon = {eps:>5}:", [round(dp_count(true, eps)) for _ in range(5)])
```

**What you will see:** with \(\varepsilon = 0.01\), the published counts jump around by hundreds. With \(\varepsilon = 10\), they are almost exactly 1234. That is the privacy versus accuracy trade-off, in numbers.

**Why clip in `dp_mean`?** Without a cap, one very rich person could change the average income a lot, which would reveal their presence. Capping values between `lower` and `upper` limits how much one person can affect the sum.

Three important properties:

- **Privacy is a budget.** Every answer you publish uses some of it. Answering questions with \(\varepsilon_1, \varepsilon_2, \dots\) uses \(\varepsilon_1 + \varepsilon_2 + \dots\) in total. If you allow unlimited questions, privacy eventually disappears.
- **Safe after publication.** Anything computed from a DP result is still DP.
- **Small groups suffer most.** Noise of plus or minus 10 does not matter for a district of 50,000 people, but it destroys the result for a village of 30.

The US Census Bureau used differential privacy for the 2020 census. Tools include OpenDP, Google's differential privacy libraries, and Tumult Analytics (which works with Spark).

## 13.5 Fairness and bias

Bias can enter at every stage:

- **Who is in the data:** some groups are missing or under-represented.
- **How labels were made:** if past decisions were discriminatory, a model trained on them learns the same discrimination.
- **Hidden stand-ins:** location often acts as a stand-in for ethnicity or income, even if those are not in the data.
- **How results are used:** the same score can help or harm depending on the decision attached to it.

### Checking a model group by group

```python
import numpy as np
from sklearn.metrics import roc_auc_score, recall_score

def audit(df, group, y="label", p="score", threshold=0.5):
    """Compare a model's performance across groups."""
    rows = []
    for g, d in df.groupby(group):
        rows.append({
            group: g,
            "n": len(d),                                         # group size
            "base_rate": d[y].mean(),                            # share of true positives
            "auc": roc_auc_score(d[y], d[p]) if d[y].nunique() > 1 else np.nan,
            "true_positive_rate": recall_score(d[y], d[p] >= threshold),   # positives correctly found
            "flag_rate": (d[p] >= threshold).mean(),             # share of people flagged
        })
    return pd.DataFrame(rows)

print(audit(scored_pdf, "urban_rural"))
```

**How to read the table:** if the model finds 80% of true cases in urban areas but only 50% in rural areas, it works less well for rural people. That needs explaining and fixing before the model is used.

There are several definitions of fairness. Three common ones:

- **demographic parity:** every group is flagged at the same rate;
- **equal opportunity:** every group has the same true positive rate;
- **calibration:** a score of 0.7 means the same risk in every group.

A key result (Kleinberg and colleagues 2016; Chouldechova 2017) shows that when groups have different base rates, **these cannot all be true at once**. Choosing between them is a question of values, and the people affected should have a say, not only data scientists.

## 13.6 The law

!!! warning "This is not legal advice"
    This section is a summary for teaching. Laws and rules change. For a real project, read the official texts, follow the guidance of the data protection authority, and ask your institution's legal or ethics office.

### Rwanda: Law No. 058/2021 on the protection of personal data and privacy

Rwanda's law was published in October 2021 and became fully applicable after a two-year transition period. It follows principles similar to Europe's GDPR. The key points for data scientists are:

- **Who supervises:** the National Cyber Security Authority (NCSA). Organisations that collect or process personal data must **register** with it.
- **Principles:** process data lawfully, fairly and openly; use it only for the stated purpose; collect only what you need; keep it accurate; do not keep it longer than needed; keep it secure; be able to show you followed the rules.
- **Legal reasons for processing** include consent, a contract, a legal obligation, protecting someone's life, the public interest, and legitimate interests.
- **Sensitive personal data** has stricter rules. It includes, for example, health, genetic and biometric data, ethnic or social origin, religious or political beliefs, sexual life, and criminal records.
- **People's rights** include seeing their data, correcting it, having it deleted, objecting to its use, taking it elsewhere, and not being subject to important decisions made only by an automated system.
- **Data breaches** must be reported to the authority quickly (the law sets a short deadline, measured in hours), and to the people affected when the risk to them is high.
- **Storing data outside Rwanda** needs authorisation from the NCSA, and sending data abroad needs a proper legal basis or safeguards.
- **Data protection impact assessments** are expected for risky processing. Large-scale profiling and big data projects often fall into this category.

**What this means for your projects:** before using phone, health, financial or survey data about individuals, or personal data collected from websites and APIs (Chapter 4), even when it was publicly visible:

1. identify your legal basis;
2. collect as little as possible, and replace identifiers with codes;
3. check where your cloud storage physically is;
4. write a data protection impact assessment;
5. get ethics approval (from your institution's ethics committee, and the Rwanda National Ethics Committee for health research).

### Other frameworks

- **African Union Convention on Cyber Security and Personal Data Protection** (the Malabo Convention): adopted in 2014, in force since 2023.
- **AU Data Policy Framework** (2022): encourages data to move between African countries while protecting rights and sovereignty.
- National laws across the continent, for example Kenya's Data Protection Act (2019), Nigeria's Data Protection Act (2023) and South Africa's POPIA.
- **Europe's GDPR** applies when you process data about people in the EU, which matters for international research partnerships.
- Rwanda's national policies on data (for example the Data Revolution Policy) and on artificial intelligence (the National AI Policy) describe the government's direction on open data, data sharing and responsible AI.

## 13.7 Good data governance in practice

| Practice | What it means |
|---|---|
| Know your data | Keep a list of the data you hold, labelled public, internal, personal or sensitive |
| Limit access | Give each person only the access they need, and keep a log of who accessed what |
| Pseudonymise | Replace identifiers with codes made using a secret key |
| Delete on time | Delete data when its purpose is finished. Lakehouse tables make this practical (`DELETE`, then `VACUUM`) |
| Document | Write "datasheets" for datasets and "model cards" for models |
| Share carefully | Publish summaries with small groups removed, or with differential privacy, not individual records |

**Why a secret key?** A phone number has only about 10 digits, so a computer can try all possible numbers in minutes. If you simply hash phone numbers, an attacker can hash every possible number and match them back. With a secret key (HMAC), the codes cannot be reversed without the key.

```python
import hashlib
import hmac
import os

SECRET = os.environ["PSEUDO_KEY"].encode()    # keep the key in a safe place, never in your code

def pseudonymise(msisdn: str) -> str:
    """Turn a phone number into a code that cannot be reversed without the secret key."""
    return hmac.new(SECRET, msisdn.encode(), hashlib.sha256).hexdigest()[:16]
```

The same phone number always gives the same code, so you can still join tables and count transactions per person, without knowing who they are.

## 13.8 Case studies for discussion

1. **Predicting poverty from phone data.** A famous study (Blumenstock, Cadamuro and On, *Science*, 2015) used Rwandan phone records to predict wealth. Discuss: Did people consent? Who benefits? Could it be misused? How accurate is it for people without phones?
2. **Mobility data during COVID-19.** Several African countries used summarised phone movement data to guide lockdown decisions. What made this acceptable? What could have gone wrong?
3. **Credit scoring from smartphones.** Digital lenders in East Africa score borrowers using their phone data. Discuss transparency, the right not to be judged only by a machine, and how debts are collected.
4. **Satellite images and privacy.** Maps of every building support planning and disaster response, but could also support surveillance or evictions. Where should the line be?

## Lab 13: Privacy in practice

!!! example "Lab notebook"
    Work through this lab in the notebook **`labs/notebooks/lab13_privacy.ipynb`** from the course repository, or [open it in Google Colab](https://colab.research.google.com/github/seknewna/big-data-analytics-aims/blob/main/labs/notebooks/lab13_privacy.ipynb). In class we do the core steps together; the steps below are the full lab, to finish on your own.

1. Take a survey dataset (a public-use file from NISR or the DHS Program, or synthetic data generated with `faker`). Compute the share of unique people on a set of quasi-identifiers.
2. Generalise and suppress until k = 10. Measure what you lost, for example how a regression coefficient or a cross-tabulation changed.
3. Publish counts per district with the Laplace mechanism for \(\varepsilon\) = 0.1, 1 and 10. Plot the relative error against the true count.
4. Audit a model for differences between groups (for example urban and rural).
5. Write a one-page data protection note for your capstone: the data, the purpose, the legal basis, the risks and how you will reduce them.

## Check yourself

1. Why are hashed phone numbers not anonymous?
2. A system answers unlimited differentially private questions, each with \(\varepsilon = 0.1\). What is the problem?
3. Under Rwanda's law, what should you check before storing personal data in a European cloud region?

??? success "Answer to question 2"
    Privacy loss adds up. After 100 questions, the total is \(\varepsilon = 10\), which gives very weak protection. After 1,000 questions, the data is effectively exposed. A system must set a total budget and stop answering when it is used up.

## Further reading

- Dwork and Roth (2014). *The Algorithmic Foundations of Differential Privacy* (free online).
- Barocas, Hardt and Narayanan. *Fairness and Machine Learning* (free at fairmlbook.org).
- de Montjoye et al. (2013). *Unique in the Crowd: The privacy bounds of human mobility*. Scientific Reports.
- Gebru et al. (2021). *Datasheets for Datasets*. Communications of the ACM.
- The official text of Law No. 058/2021 (Official Gazette of Rwanda) and guidance from the NCSA: [cyber.gov.rw](https://cyber.gov.rw/)
