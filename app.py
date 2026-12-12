"""
CV Match - the interface of the job recommender (Stage 5).

    streamlit run app.py          # from the repository folder, after src/processing.py

Pages: the 10 best open jobs for a CV, the skills to learn, the answers of Stage 4, and the
limits of the data. The work is done by src/recommend.py and src/answers.py; this file only
shows it. A CV stays in the memory of this computer: only the yes/no answers are saved.
"""
import re
import sys
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent
sys.path[:0] = [str(ROOT), str(ROOT / "src")]
import answers  # noqa: E402
import bda  # noqa: E402
import recommend  # noqa: E402

DATA = ROOT / "data"
ANSWERS = ROOT / "docs" / "answers"
COUNTRIES = ["Germany", "United Kingdom", "France", "Netherlands", "Switzerland"]
IN_CV, NOT_IN_CV = "#0f766e", "#e58a2b"
FEW_ROLES = 50                       # below this number of adverts, shares are very uncertain

st.set_page_config(page_title="CV Match", page_icon=":material/work:", layout="wide")


# =============================================================== data, loaded once
@st.cache_resource(show_spinner="Starting Spark and loading the jobs (about 20 seconds)...")
def load():
    spark = bda.spark("a2-humanitarian-app", memory="4g")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext.setLogLevel("ERROR")
    recommender = recommend.Recommender(spark, DATA)
    facts = answers.load_facts(spark, DATA / "gold")
    facts = facts[~facts["repost"]]
    return recommender, facts, recommender.jobs.count()


@st.cache_data(show_spinner="Comparing the CV with the open jobs...", max_entries=20)
def best_jobs(text, languages, levels, countries):
    return load()[0].recommend(text, languages=languages, levels=levels, countries=countries)


@st.cache_data(show_spinner=False, max_entries=20)
def skills_of(text):
    """The skills of the CV alone: they do not depend on the filters."""
    return load()[0].read_cv(text)[1]


# =============================================================== small helpers
def plain(text):
    """Show text from the adverts as it is, without Markdown effects."""
    return re.sub(r"([\\`*_{}\[\]()#+\-.!|~$:<>])", r"\\\1", str(text))


def badges(skills, color):
    return " ".join(f":{color}-badge[{plain(s)}]" for s in skills)


def listed(text):
    return [s for s in text.split(", ") if s]


def need_cv():
    """The CV text, or a message and the end of the page if there is none yet."""
    if not cv_text.strip():
        st.info("Add a CV in the panel on the left to start.", icon=":material/description:")
        st.stop()
    return cv_text


# =============================================================== pages
def page_jobs():
    st.title("Jobs for you")
    text = need_cv()
    levels = sorted({x for name in st.session_state.levels for x in recommend.LEVELS[name]})
    try:
        top, cv_skills = best_jobs(text, st.session_state.languages, levels, st.session_state.countries)
    except ValueError as problem:
        st.error(str(problem))
        return
    if top.empty:
        st.warning("No open job passes these filters. Remove one of them in the panel on the left.")
        return
    st.caption(f"The {len(top)} closest of the {n_jobs:,} open jobs, after your filters. "
               f"{len(cv_skills)} skills found in this CV.")
    with st.expander("Skills found in this CV"):
        st.markdown(badges(cv_skills, "green") or "None of the skills we know.")

    if st.session_state.get("job") not in set(top["url"]):
        st.session_state.job = top["url"][0]
    left, right = st.columns([5, 6], gap="medium")
    with left, st.container(height=640, border=False):
        for job in top.itertuples():
            job_card(job)
    job = top[top["url"] == st.session_state.job].iloc[0]
    with right, st.container(border=True):
        job_details(job)
        judge(top, job)


def job_card(job):
    shown = job.url == st.session_state.job
    n_shared = len(listed(job.shared_skills))
    with st.container(border=True):
        st.markdown(f"**{job.rank}\\. {plain(job.title)}**")
        st.caption(f"{plain(job.company)} · {plain(job.country)}  \n"
                   f"{n_shared} shared skill{'' if n_shared == 1 else 's'} · similarity {job.similarity:.2f}")

        def choose(url=job.url):
            st.session_state.job = url
        st.button("Shown on the right" if shown else "See this job", key=f"see_{job.rank}",
                  on_click=choose, disabled=shown)


def job_details(job):
    level = "Level not stated" if job.experience == "Not stated" else job.experience
    st.subheader(plain(job.title), anchor=False)
    st.caption(plain(job.company))
    st.markdown(badges([job.country, level, f"Advert in {job.written_in}"], "gray"))
    shared, other = listed(job.shared_skills), listed(job.other_skills_asked)
    st.markdown(f"**Skills you already have ({len(shared)})**")
    st.markdown(badges(shared, "green") or "No skill in common: the texts only use similar words.")
    st.markdown(f"**Also named in the advert ({len(other)})**")
    st.markdown(badges(other, "orange") or "Nothing else.")
    if str(job.url).startswith("https://"):
        st.link_button("Open the advert", job.url, type="primary", icon=":material/open_in_new:")


def judge(top, job):
    """Yes or no for each job, saved in the same file as src/recommend.py uses."""
    st.divider()
    st.markdown("**Would you really apply?**")
    if not result_name:
        st.caption("This is for your own CV: upload or paste it, and give it a short name.")
        return
    path = recommend.OUT / f"{result_name}.csv"
    saved = {}
    if path.exists():
        old = pd.read_csv(path, dtype=str, keep_default_na=False).set_index("url")
        saved = old[["would_apply", "why"]].to_dict("index")
    mine = saved.get(job.url, {"would_apply": "", "why": ""})
    key = f"{result_name}_{job.url}"
    answer = mine["would_apply"].strip().lower()
    with st.form(key=f"form_{key}", border=False):
        choice = st.radio("Would you really apply?", ["yes", "no"], horizontal=True, format_func=str.capitalize,
                          index=["yes", "no"].index(answer) if answer in ("yes", "no") else None,
                          label_visibility="collapsed", key=f"choice_{key}")
        why = st.text_input("Why? (optional)", value=mine["why"], key=f"why_{key}")
        if st.form_submit_button("Save my answer"):
            if choice is None:
                st.warning("Choose yes or no first.")
            else:
                table = recommend.save(top, path)
                table.loc[table["url"] == job.url, ["would_apply", "why"]] = [choice, why]
                table.to_csv(path, index=False)
                saved = table.set_index("url")[["would_apply", "why"]].to_dict("index")
                st.success("Saved.")
    done = [saved[u]["would_apply"].strip().lower() for u in top["url"] if u in saved]
    done = [d for d in done if d in ("yes", "no")]
    st.caption(f"{len(done)} of {len(top)} jobs judged, {done.count('yes')} yes. Choose your filters before you "
               "start: when the list changes, the answers for jobs that leave it are lost.")


def page_skills():
    st.title("Skills to learn")
    cv_skills = set(skills_of(need_cv()))
    roles = facts[facts["is_data_role"]]
    if st.session_state.countries:
        roles = roles[roles["country"].isin(st.session_state.countries)]
    where = ", ".join(st.session_state.countries) or "all countries"
    st.caption(f"What employers ask of data roles ({where}), compared with your CV")
    if roles.empty:
        st.warning("There is no data role in these countries.")
        return
    share = answers.skill_flags(roles, answers.DATA_SKILLS).mean().sort_values(ascending=False, kind="stable").head(12)
    table = pd.DataFrame({"skill": share.index, "share": share.values,
                          "where": ["in your CV" if s in cv_skills else "not in your CV" for s in share.index]})
    table["label"] = [f"{100 * x:.0f}%" for x in table["share"]]
    have, missing = table[table["where"] == "in your CV"], table[table["where"] != "in your CV"]

    a, b, c = st.columns([4, 5, 3])
    a.metric("Top 12 skills you have", f"{len(have)} of {len(table)}", border=True)
    b.metric("Most asked, not in your CV", missing["skill"].iloc[0] if len(missing) else "none", border=True)
    c.metric("Data roles compared", f"{len(roles):,}", border=True)
    if len(roles) < FEW_ROLES:
        st.warning(f"Only {len(roles)} data roles here: the shares are very uncertain.")

    base = alt.Chart(table).encode(
        y=alt.Y("skill:N", sort=None, title=None, axis=alt.Axis(labelFontSize=13, labelLimit=200)),
        x=alt.X("share:Q", title="share of data roles that name the skill", axis=alt.Axis(format="%", tickCount=6)),
        tooltip=[alt.Tooltip("skill", title="Skill"), alt.Tooltip("label", title="Data roles"),
                 alt.Tooltip("where", title="Your CV")])
    bars = base.mark_bar(size=18, cornerRadiusEnd=4).encode(
        color=alt.Color("where:N", scale=alt.Scale(domain=["in your CV", "not in your CV"], range=[IN_CV, NOT_IN_CV]),
                        legend=alt.Legend(title=None, orient="top")))
    st.altair_chart((bars + base.mark_text(align="left", dx=5, fontSize=12).encode(text="label"))
                    .properties(height=390), width="stretch")
    st.caption("A skill counts when the advert names it, even as “nice to have”. "
               "With this number of adverts, skills with similar shares can easily change places.")


def page_market():
    st.title("Job market")
    path = ANSWERS / "answers.md"
    if not path.exists():
        st.info("Run `python src/answers.py` first.")
        return
    _, *parts = path.read_text(encoding="utf-8").split("\n## ")
    charts = ["q1_data_skills.png", "q2_data_roles.png", "q3_reposts.png"]
    for tab, part, chart in zip(st.tabs(["Data skills", "Germany and the others", "Reposts"]), parts, charts):
        title, _, body = part.partition("\n")
        with tab:
            st.subheader(re.sub(r"^\d+\. ", "", title), anchor=False)
            st.image(str(ANSWERS / chart), width=620 if chart.startswith("q2") else 900)
            st.markdown("\n".join(line for line in body.splitlines() if not line.startswith("![")))


def page_about():
    st.title("About the data")
    data_roles = int(facts["is_data_role"].sum())
    st.markdown(f"""
**Where the jobs come from.** {n_jobs:,} adverts from the free [Arbeitnow](https://www.arbeitnow.com) API, posted from
{facts['period'].min()} to {facts['period'].max()}, after we removed reposts. They were open on the day we collected them;
some may be closed now. {data_roles} of them are data roles.

**How the list is made.** Your CV goes through the same steps as the adverts: words and word pairs, weighted by how rare
they are (TF-IDF). Jobs are ranked by cosine similarity, from 0 (no word in common) to 1 (same text). A CV and an advert
are different kinds of text, so 0.1 to 0.2 is already a good score. It is **not** the chance of getting the job.

**What it cannot do**
- Almost all jobs are in five European countries, and very few are humanitarian.
- It compares words, not meaning: it does not know your years of experience or your right to work in a country.
- Many adverts do not state a level. The level filter keeps them, so a senior job can still appear.
- A skill that is missing from our vocabulary (built from Wikipedia, plus common tools) is not recognised.

**Your CV** is read by this computer and is not saved or sent anywhere. Only the answers you save are written, in
`docs/recommendations/`.
""")


# =============================================================== menu and panel on the left
missing = [p for p in ("gold/tfidf_model", "gold/jobs_dedup", "vocab/skills.csv") if not (DATA / p).exists()]
if missing:
    st.error(f"The data is not ready: {', '.join(missing)} missing in data/. Run the stages in README.md first.")
    st.stop()

page = st.navigation([
    st.Page(page_jobs, title="Jobs for you", icon=":material/work:", url_path="jobs", default=True),
    st.Page(page_skills, title="Skills to learn", icon=":material/school:", url_path="skills"),
    st.Page(page_market, title="Job market", icon=":material/bar_chart:", url_path="market"),
    st.Page(page_about, title="About the data", icon=":material/info:", url_path="about")])

cv_text, result_name = "", ""
with st.sidebar:
    source = st.radio("Your CV", ["Example", "Upload", "Paste"], horizontal=True, key="source")
    if source == "Example":
        examples = sorted((ROOT / "examples").glob("*.txt"))
        chosen = st.selectbox("Invented CV", examples, key="example",
                              format_func=lambda p: p.stem.removeprefix("cv_").replace("_", " ").capitalize())
        cv_text = chosen.read_text(encoding="utf-8") if chosen else ""
    else:
        if source == "Upload":
            file = st.file_uploader("Text file (.txt), in English", type="txt", key="file")
            cv_text = file.getvalue().decode("utf-8", errors="replace") if file else ""
        else:
            cv_text = st.text_area("Text of your CV, in English", height=180, key="pasted")
        name = st.text_input("Short name for your answers", placeholder="member1", key="name",
                             help="Used as a file name on GitHub: do not write your real name.")
        result_name = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")
    st.multiselect("Languages you speak", recommend.LANGUAGE_CHOICES, default=["english"], key="languages",
                   format_func=str.capitalize, help="Hides adverts written in, or naming, another language.")
    st.multiselect("Level", list(recommend.LEVELS), key="levels", format_func=str.capitalize, placeholder="All levels")
    st.multiselect("Country", COUNTRIES, key="countries", placeholder="All countries")

recommender, facts, n_jobs = load()
page.run()
