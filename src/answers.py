"""
Stage 4 - Answer the three questions from the gold tables (tables, charts and sentences).

The questions of the brief are about ReliefWeb (humanitarian jobs since 2011, East Africa).
Arbeitnow has neither, so we ask the closest questions that its data can answer:

    1. Which data skills do employers ask for most, and did that change during the period?
    2. What do employers ask of data roles in Germany, compared with the other countries
       (experience, languages, tools)?
    3. How many adverts are reposts, and how does removing them change the answers?

Usage (from the repository folder, after src/processing.py)
-----
    python src/answers.py                      # writes docs/answers/
    python src/answers.py --data data/test    # other data: writes data/test/answers/

Every number in answers.md is filled in by this script, so the text always fits the data.
"How sure are we": one company can post many similar adverts, so adverts are not
independent. All 95% intervals come from drawing COMPANIES at random again and again
(bootstrap), not adverts.
"""
import argparse
import sys
from pathlib import Path
from statistics import NormalDist

import matplotlib
matplotlib.use("Agg")                            # draw to files, no window needed
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))                    # bda.py lives in the repository folder
import bda  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

# What we call a "data skill": chosen by hand among the skills found in the data roles.
# General programming (java, javascript, docker, git...) is left out on purpose.
DATA_SKILLS = [
    "python", "r", "sql", "excel", "power bi", "tableau", "looker", "statistics",
    "machine learning", "deep learning", "generative ai", "llm", "computer vision",
    "pytorch", "tensorflow", "scikit-learn", "pandas", "time series", "data analysis",
    "data visualization", "data management", "data engineering", "data modeling", "etl",
    "mlops", "spark", "databricks", "snowflake", "dbt", "airflow", "kafka", "bigquery",
    "postgresql", "microsoft fabric", "aws", "azure", "google cloud", "scala", "sas",
    "spss", "stata", "alteryx", "gis"]

HOME = "Germany"                                 # question 2: this country against the others
APART = "United Kingdom"                         # ...shown on its own: no second language there
LOCAL_LANGUAGES = {"Germany": ["german"], "France": ["french"], "Netherlands": ["dutch"],
                   "Switzerland": ["german", "french", "italian"]}
EXPERIENCE = ["Student or intern", "Entry level", "Experienced", "Senior",
              "Lead or manager", "Not stated"]

N_DRAWS = 2000                                   # bootstrap draws
Z95 = 1.96
BLUE, ORANGE, AQUA, INK, GREY, GRID = "#257de0", "#f47230", "#00b894", "#191919", "#666666", "#e4e4e4"


# =============================================================== one small row per advert
def load_facts(spark, gold):
    """One row per advert, without its text, so it fits easily in pandas.
    Reposts stay in, marked by two columns, so question 3 can compare with and without."""
    jobs = (spark.read.parquet(str(gold / "jobs_terms")).filter(F.size("terms") > 0)
            .select("job_id", "period", "experience", "is_data_role", "languages_asked",
                    F.element_at("organisations", 1).alias("company"),
                    F.element_at("countries", 1).alias("country"),
                    F.element_at("advert_languages", 1).alias("written_in")))
    titles = spark.read.parquet(str(gold / "jobs_terms")).select(
        "job_id", F.lower(F.trim("title")).alias("t"))
    pairs = spark.read.parquet(str(gold / "repost_pairs"))
    # any earlier advert with (almost) the same text / ...and also with the same title
    reposts = (pairs.join(titles.toDF("kept_id", "t1"), "kept_id")
               .join(titles.toDF("dup_id", "t2"), "dup_id")
               .groupBy(F.col("dup_id").alias("job_id"))
               .agg(F.max(F.col("t1") == F.col("t2")).alias("repost_same_title"))
               .withColumn("repost", F.lit(True)))
    skills = (spark.read.parquet(str(gold / "job_skills_with_reposts"))
              .groupBy("job_id").agg(F.collect_set("skill").alias("skills")))
    facts = (jobs.join(reposts, "job_id", "left").join(skills, "job_id", "left")
             .fillna(False, ["repost", "repost_same_title"]).orderBy("job_id").toPandas())
    facts["skills"] = [set() if s is None else set(s) for s in facts["skills"]]
    facts["local_language"] = [
        w in ("German", "French", "Dutch") or bool(set(asked) & set(LOCAL_LANGUAGES.get(c, [])))
        for w, asked, c in zip(facts["written_in"], facts["languages_asked"], facts["country"])]
    return facts


def skill_flags(facts, skills):
    """True/False table: one row per advert, one column per skill."""
    return pd.DataFrame({s: [s in found for found in facts["skills"]] for s in skills},
                        index=facts.index)


# =============================================================== how sure are we
def draw_shares(flags, companies):
    """Shares of True per column in N_DRAWS random draws of companies (with replacement)."""
    ids, names = pd.factorize(companies)
    true = np.zeros((len(names), flags.shape[1]))
    np.add.at(true, ids, flags.to_numpy(float))
    size = np.bincount(ids, minlength=len(names))
    rng = np.random.default_rng(42)
    times = rng.multinomial(len(names), np.full(len(names), 1 / len(names)), size=N_DRAWS)
    return (times @ true) / (times @ size)[:, None]


def share_table(flags, companies):
    """Share of adverts with each flag, with a 95% interval."""
    low, high = np.percentile(draw_shares(flags, companies), [2.5, 97.5], axis=0)
    return pd.DataFrame({"n": flags.sum(), "share": flags.mean(), "low": low, "high": high})


def compare(flags, companies, in_a):
    """Share in group A minus share in group B, with a 95% interval for the difference.
    `clear` is True if the interval leaves out zero even after we allow for the number of
    rows we look at (Bonferroni): among 20 rows, one looks "different" by chance alone."""
    in_a = np.asarray(in_a)
    both = np.hstack([flags.to_numpy() & in_a[:, None], flags.to_numpy() & ~in_a[:, None],
                      in_a[:, None], ~in_a[:, None]])
    k = flags.shape[1]
    d = draw_shares(pd.DataFrame(both), companies)
    with np.errstate(divide="ignore", invalid="ignore"):
        drawn = d[:, :k] / d[:, [2 * k]] - d[:, k:2 * k] / d[:, [2 * k + 1]]
    spread = np.nanstd(drawn, axis=0)
    out = pd.DataFrame({"n_a": flags[in_a].sum(), "n_b": flags[~in_a].sum(),
                        "share_a": flags[in_a].mean(), "share_b": flags[~in_a].mean()})
    out["difference"] = out["share_a"] - out["share_b"]
    out["low"], out["high"] = out["difference"] - Z95 * spread, out["difference"] + Z95 * spread
    z_strict = NormalDist().inv_cdf(1 - 0.025 / k)
    out["clear"] = out["difference"].abs() > z_strict * spread
    return out


# =============================================================== the three questions
def question_1(facts):
    """Data skills in the data roles; change between the first and second half of the period."""
    kept = facts[~facts["repost"]]
    roles = kept[kept["is_data_role"]]
    top = share_table(skill_flags(roles, DATA_SKILLS), roles["company"])
    top = top.sort_values(["share", "n"], ascending=False)
    top["share_all_adverts"] = skill_flags(kept, DATA_SKILLS).mean()

    # two halves with about the same number of adverts; all adverts, to have enough of them
    n_until = kept.groupby("period").size().cumsum()
    last_early = (n_until - len(kept) / 2).abs().idxmin()
    late = kept["period"] > last_early
    frequent = list(top.index[:15])
    change = compare(skill_flags(kept, frequent), kept["company"], late)
    change.columns = ["n_late", "n_early", "share_late", "share_early"] + list(change.columns[4:])
    any_skill = skill_flags(kept, DATA_SKILLS).any(axis=1)
    by_day = pd.DataFrame({"n_adverts": kept.groupby("period").size(),
                           "share_any_data_skill": any_skill.groupby(kept["period"]).mean(),
                           "share_data_roles": kept.groupby("period")["is_data_role"].mean()})
    info = {"last_early": last_early, "n_early": int((~late).sum()), "n_late": int(late.sum()),
            "any_skill": any_skill.mean(), "n_roles": len(roles)}
    return top, change, by_day, info


def question_2(facts):
    """Data roles in HOME against the other countries: experience, languages, tools."""
    roles = facts[~facts["repost"] & facts["is_data_role"]]
    at_home = roles["country"] == HOME
    experience = pd.DataFrame({e: roles["experience"] == e for e in EXPERIENCE})
    languages = pd.DataFrame({
        "Written in English": roles["written_in"] == "English",
        "Names English": [("english" in a) for a in roles["languages_asked"]],
        "Needs a local language": roles["local_language"]})
    top = skill_flags(roles, DATA_SKILLS).sum().sort_values(ascending=False).index[:12]
    parts = {"Experience": experience, "Languages": languages,
             "Tools and skills": skill_flags(roles, top)}
    flags = pd.concat(parts, axis=1)
    out = compare(flags, roles["company"], at_home)
    out.columns = ["n_home", "n_other", "share_home", "share_other"] + list(out.columns[4:])
    # the same comparison without the UK, where nobody needs a second language
    apart = roles["country"] == APART
    rest = compare(flags[~apart], roles["company"][~apart], at_home[~apart])
    out["share_apart"], out["share_rest"] = flags[apart].mean(), rest["share_b"]
    out["rest_difference"], out["rest_low"], out["rest_high"] = rest["difference"], rest["low"], rest["high"]
    out["rest_clear"] = rest["clear"]
    out.index.names = ["part", "item"]
    by_country = roles.groupby("country").agg(
        data_roles=("job_id", "size"), local_language=("local_language", "mean"),
        senior_or_lead=("experience", lambda e: e.isin(["Senior", "Lead or manager"]).mean()))
    return out, by_country.sort_values("data_roles", ascending=False), int(at_home.sum()), len(roles)


def question_3(facts):
    """The main results computed three times: with all adverts, without the reposts that
    also have the same title, and without every repost."""
    versions = {"all adverts": facts, "without same-title reposts": facts[~facts["repost_same_title"]],
                "without any repost": facts[~facts["repost"]]}
    results, ranks = {}, {}
    for name, v in versions.items():
        roles = v[v["is_data_role"]]
        home = roles[roles["country"] == HOME]
        skills = skill_flags(v, DATA_SKILLS)
        results[name] = {
            "adverts": len(v), "data roles": len(roles),
            "share of data roles": len(roles) / len(v),
            f"share of adverts in {HOME}": (v["country"] == HOME).mean(),
            "share naming a data skill": skills.any(axis=1).mean(),
            f"{HOME} data roles needing a local language": home["local_language"].mean(),
            "other data roles needing a local language":
                roles[roles["country"] != HOME]["local_language"].mean()}
        ranks[name] = skills.mean()
    skills = pd.DataFrame(ranks)
    skills = skills.sort_values("without any repost", ascending=False)
    skills["change"] = skills["without any repost"] - skills["all adverts"]
    return pd.DataFrame(results), skills


# =============================================================== charts
def clean_axes(ax, title):
    ax.set_title(title, loc="left", fontsize=10.5, color=INK, fontweight="bold")
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(length=0, labelsize=9, colors=GREY)
    ax.tick_params(axis="y", labelcolor=INK)
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def percent(ax, signed=False):
    ax.xaxis.set_major_formatter(lambda x, _: f"{100 * x:+.0f}" if signed and x else f"{100 * x:.0f}")


def save(fig, path):
    fig.savefig(path, dpi=200, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def chart_1(top, change, info, path):
    fig, (left, right) = plt.subplots(1, 2, figsize=(10, 5.2), layout="constrained")
    t = top.head(15).iloc[::-1]
    left.barh(t.index, t["share"], height=0.6, color=BLUE)
    left.hlines(t.index, t["low"], t["high"], color=INK, linewidth=1.2)
    clean_axes(left, f"Share of the {info['n_roles']} data roles naming each skill")
    left.set_xlabel("% of data roles (line: 95% interval)", color=GREY, fontsize=9)
    left.set_xlim(0)
    percent(left)
    c = change.loc[t.index]
    right.axvline(0, color=GREY, linewidth=1)
    right.hlines(c.index, c["low"], c["high"], color=BLUE, linewidth=2)
    right.plot(c["difference"], c.index, "o", color=BLUE, markersize=7)
    clean_axes(right, "Change from the first to the second half, all adverts")
    right.set_xlabel("change in % points (line: 95% interval)", color=GREY, fontsize=9)
    percent(right, signed=True)
    save(fig, path)


def chart_2(table, by_country, path):
    n_home, n_apart = by_country.data_roles[HOME], by_country.data_roles[APART]
    n_rest = by_country.data_roles.sum() - n_home - n_apart
    parts = list(table.index.get_level_values("part").unique())
    fig, axes = plt.subplots(len(parts), 1, figsize=(7.5, 8), sharex=True, layout="constrained",
                             height_ratios=[len(table.loc[p]) for p in parts])
    for ax, part in zip(axes, parts):
        t = table.loc[part].iloc[::-1]
        three = t[["share_home", "share_apart", "share_rest"]]
        ax.hlines(t.index, three.min(axis=1), three.max(axis=1), color="#c4c4c4", linewidth=2)
        for column, marker, color, label in [
                ("share_rest", "D", AQUA, f"France, Netherlands, Switzerland ({n_rest})"),
                ("share_apart", "s", ORANGE, f"{APART} ({n_apart} adverts)"),
                ("share_home", "o", BLUE, f"{HOME} ({n_home} adverts)")]:
            ax.plot(t[column], t.index, marker, color=color, markersize=8,
                    markeredgecolor="white", label=label, clip_on=False, zorder=3)
        clean_axes(ax, part)
        ax.set_ylim(-0.6, len(t) - 0.4)
        ax.set_yticks(range(len(t)), t.index)
        percent(ax)
    axes[-1].set_xlabel("% of data roles", color=GREY, fontsize=9)
    axes[-1].set_xlim(0)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles[::-1], labels[::-1], loc="outside upper left", ncols=3, frameon=False, fontsize=9)
    save(fig, path)


def chart_3(facts, skills, path):
    fig, (left, right) = plt.subplots(1, 2, figsize=(10, 4.6), layout="constrained")
    days = facts.groupby("period").agg(n=("job_id", "size"), same=("repost_same_title", "sum"),
                                       any=("repost", "sum"))
    days = days[days["n"] >= 30].iloc[::-1]             # a day with few adverts says nothing
    same, other = days["same"] / days["n"], (days["any"] - days["same"]) / days["n"]
    left.barh(days.index, same, height=0.6, color=BLUE, edgecolor="white", label="same title")
    left.barh(days.index, other, left=same, height=0.6, color=ORANGE, edgecolor="white",
              label="different title")
    clean_axes(left, "Reposts, by day")
    left.set_xlabel("% of the adverts of the day", color=GREY, fontsize=9)
    percent(left)
    left.legend(loc="upper left", bbox_to_anchor=(0, -0.14), ncols=2, frameon=False, fontsize=9)
    s = skills.head(12).iloc[::-1]
    right.hlines(s.index, s["all adverts"], s["without any repost"], color="#c4c4c4", linewidth=2)
    right.plot(s["all adverts"], s.index, "s", color=ORANGE, markersize=8,
               markeredgecolor="white", label="with reposts")
    right.plot(s["without any repost"], s.index, "o", color=BLUE, markersize=8,
               markeredgecolor="white", label="without reposts")
    clean_axes(right, "Data skills in all adverts, with and without reposts")
    right.set_xlabel("% of adverts", color=GREY, fontsize=9)
    right.set_xlim(0)
    percent(right)
    right.legend(loc="upper left", bbox_to_anchor=(0, -0.14), ncols=2, frameon=False, fontsize=9)
    save(fig, path)


# =============================================================== the sentences
def pct(x):
    return f"{100 * x:.0f}%"


def points(x):
    return f"{100 * x:+.1f} points"


def names(items):
    items = list(items)
    return items[0] if len(items) == 1 else ", ".join(items[:-1]) + " and " + items[-1]


def write_answers(path, facts, q1, q2, q3):
    top, change, by_day, info = q1
    table, by_country, n_home, n_roles = q2
    results, skills = q3
    n, n_rep, n_same = len(facts), int(facts["repost"].sum()), int(facts["repost_same_title"].sum())
    first, last = facts["period"].min(), facts["period"].max()

    best = [f"{s} ({pct(top.share[s])})" for s in top.index[:5]]
    clear = change[change["clear"]]
    if len(clear):
        moved = names(f"{s} ({points(r.difference)})" for s, r in clear.iterrows())
        trend = (f"The share of {moved} changed more than chance explains. With only two halves of "
                 "a short period, we still cannot say that it is a trend.")
    else:
        biggest = change["difference"].abs().idxmax()
        trend = (f"None of these {len(change)} skills changed clearly. The largest change is {biggest}, "
                 f"{points(change.difference[biggest])}, with a 95% interval from "
                 f"{points(change.low[biggest])} to {points(change.high[biggest])}.")

    clear2 = table[table["clear"]]
    diffs = (names(f"{i} ({pct(r.share_home)} against {pct(r.share_other)})"
                   for (_, i), r in clear2.iterrows()) if len(clear2) else "none of them")
    need = table.loc[("Languages", "Needs a local language")]
    clear_rest = [i for (_, i), r in table.iterrows() if r.rest_clear]
    senior = table.loc["Experience"].loc[["Senior", "Lead or manager"]].sum()

    r_all, r_none = results["all adverts"], results["without any repost"]
    key = [s for s in skills.index[:15]]
    order_all = list(skills["all adverts"].sort_values(ascending=False).index[:5])
    same_order = order_all == list(skills.index[:5])
    most = skills.loc[key, "change"].abs().idxmax()
    other = "other data roles needing a local language"
    home_l = f"{HOME} data roles needing a local language"

    text = f"""<!-- written by src/answers.py: do not edit by hand, run the script again -->
# Stage 4: answers to the three questions

Data: {n:,} adverts with text, posted from {first} to {last} and listed on Arbeitnow when we collected them.
Intervals are 95% intervals, computed by drawing companies at random (bootstrap). We call a difference
"clear" only if it remains after allowing for the number of comparisons made.

## 1. Which data skills are asked for most, and did that change?

![Data skills](q1_data_skills.png)

In the {info['n_roles']} data roles, the skills named most often are {names(best)}. {pct(info['any_skill'])} of **all**
adverts, data roles or not, name at least one data skill. {trend}

**How sure are we?** Sure about the first places: the interval for {top.index[0]} is {pct(top.low.iloc[0])} to {pct(top.high.iloc[0])}.
Less sure about the order further down, where the intervals overlap. We cannot say which skills are *growing*:
the first half of the data is {first} to {info['last_early']} ({info['n_early']:,} adverts) and the second half has {info['n_late']:,},
and demand does not change visibly in days. The API also lists only adverts that are still open, so jobs of the
first days that closed quickly are missing. A skill is counted when it is named, even as "nice to have", and a
skill that is missing from our vocabulary is not counted at all.

## 2. Data roles in {HOME}, compared with the other countries

![Data roles by country](q2_data_roles.png)

We compare {n_home} data roles in {HOME} with {n_roles - n_home} in {names(c for c in by_country.index if c != HOME)}.
Clear differences: {diffs}.
In {HOME}, {pct(need.share_home)} of the data roles need a local language (the advert is written in it, or names it),
against {pct(need.share_other)} elsewhere. But this is mostly the effect of the {APART}, where the local language is
English and the share is 0% by definition. In France, the Netherlands and Switzerland together it is
{pct(need.share_rest)}: {points(need.rest_difference)} between {HOME} and them, interval {points(need.rest_low)} to {points(need.rest_high)}.
Without the {APART}, the clear differences are: {names(clear_rest) if clear_rest else "none"}. Senior and lead roles are {pct(senior.share_home)} of the data roles in {HOME}
and {pct(senior.share_other)} elsewhere.

**How sure are we?** Sure that {HOME} and the {APART} differ on languages. Not sure about most tools and experience levels: with {n_home} adverts, a difference
below about {100 * Z95 * (0.25 / n_home + 0.25 / (n_roles - n_home)) ** 0.5:.0f} points can be chance. {pct((facts[~facts.repost & facts.is_data_role].experience == 'Not stated').mean())} of the data roles do not state
the experience they want, and British employers fill in that field less often, so do not read much into the
"Experienced" row. We find data roles from their title only, which misses some and adds a few doubtful ones.

## 3. How many adverts are reposts, and what do they change?

![Reposts](q3_reposts.png)

{n_rep:,} of {n:,} adverts ({pct(n_rep / n)}) repeat the text of an earlier advert (at least 80% of the same words and word pairs).
{n_same:,} of them also have the same title. The other {n_rep - n_same:,} have a different title: the same job in other words or in
another town, but also different jobs of one company that share a text.

Removing them {'does not change' if same_order else 'changes'} the order of the five most frequent data skills in all adverts ({names(skills.index[:5])}).
Among the 15 most frequent, the share of {most} changes most: {points(skills.change[most])}. The share of adverts that name a data skill goes
from {pct(r_all['share naming a data skill'])} to {pct(r_none['share naming a data skill'])}. Data roles that need a local language
go from {pct(r_all[home_l])} to {pct(r_none[home_l])} in {HOME} and from {pct(r_all[other])} to {pct(r_none[other])} elsewhere.

**How sure are we?** Sure about the number of near-identical texts: comparing every pair of adverts one by one, without
MinHash, gives the check in `checks.md`. Not sure that each one is "the same job": that depends on the definition, so
`q3_versions.csv` gives every result for both. A job reposted with a rewritten text is not found, and
jobs reposted after more than the few days we cover cannot be found.
"""
    Path(path).write_text(text)


def run(spark, data, out):
    """Everything: tables (CSV), charts (PNG) and answers.md in the folder `out`."""
    out.mkdir(parents=True, exist_ok=True)
    facts = load_facts(spark, data / "gold")
    q1, q2, q3 = question_1(facts), question_2(facts), question_3(facts)
    for table, name in [(q1[0], "q1_top_skills"), (q1[1], "q1_change"), (q1[2], "q1_by_day"),
                        (q2[0], "q2_data_roles"), (q2[1], "q2_by_country"),
                        (q3[0], "q3_versions"), (q3[1], "q3_skills")]:
        table.round(4).to_csv(out / f"{name}.csv")
    chart_1(q1[0], q1[1], q1[3], out / "q1_data_skills.png")
    chart_2(q2[0], q2[1], out / "q2_data_roles.png")
    chart_3(facts, q3[1], out / "q3_reposts.png")
    write_answers(out / "answers.md", facts, q1, q2, q3)
    print(f"answers, charts and tables saved in {out}")
    return facts, q1, q2, q3


def output_folder(data_arg):
    return ROOT / "docs" / "answers" if data_arg == "data" else ROOT / data_arg / "answers"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data", help="data folder (default: data)")
    args = ap.parse_args()
    data = ROOT / args.data
    if not (data / "gold" / "job_skills_with_reposts").exists():
        raise SystemExit(f"{data / 'gold'} is missing or incomplete: run src/processing.py first.")
    spark = bda.spark("a2-humanitarian-stage4", memory="4g")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    run(spark, data, output_folder(args.data))
    spark.stop()


if __name__ == "__main__":
    main()
