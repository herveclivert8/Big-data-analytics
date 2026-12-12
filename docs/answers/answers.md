<!-- written by src/answers.py: do not edit by hand, run the script again -->
# Stage 4: answers to the three questions

Data: 4,559 adverts with text, posted from 2026-12-04 to 2026-12-11 and listed on Arbeitnow when we collected them.
Intervals are 95% intervals, computed by drawing companies at random (bootstrap). We call a difference
"clear" only if it remains after allowing for the number of comparisons made.

## 1. Which data skills are asked for most, and did that change?

![Data skills](q1_data_skills.png)

In the 243 data roles, the skills named most often are python (61%), sql (51%), machine learning (30%), data engineering (23%) and aws (23%). 37% of **all**
adverts, data roles or not, name at least one data skill. None of these 15 skills changed clearly. The largest change is python, +1.6 points, with a 95% interval from -1.4 points to +4.7 points.

**How sure are we?** Sure about the first places: the interval for python is 54% to 68%.
Less sure about the order further down, where the intervals overlap. We cannot say which skills are *growing*:
the first half of the data is 2026-12-04 to 2026-12-08 (1,822 adverts) and the second half has 2,005,
and demand does not change visibly in days. The API also lists only adverts that are still open, so jobs of the
first days that closed quickly are missing. A skill is counted when it is named, even as "nice to have", and a
skill that is missing from our vocabulary is not counted at all.

## 2. Data roles in Germany, compared with the other countries

![Data roles by country](q2_data_roles.png)

We compare 67 data roles in Germany with 176 in United Kingdom, Netherlands, France and Switzerland.
Clear differences: Names English (63% against 23%) and Needs a local language (64% against 27%).
In Germany, 64% of the data roles need a local language (the advert is written in it, or names it),
against 27% elsewhere. But this is mostly the effect of the United Kingdom, where the local language is
English and the share is 0% by definition. In France, the Netherlands and Switzerland together it is
57%: +6.9 points between Germany and them, interval -13.2 points to +26.9 points.
Without the United Kingdom, the clear differences are: none. Senior and lead roles are 36% of the data roles in Germany
and 49% elsewhere.

**How sure are we?** Sure that Germany and the United Kingdom differ on languages. Not sure about most tools and experience levels: with 67 adverts, a difference
below about 14 points can be chance. 28% of the data roles do not state
the experience they want, and British employers fill in that field less often, so do not read much into the
"Experienced" row. We find data roles from their title only, which misses some and adds a few doubtful ones.

## 3. How many adverts are reposts, and what do they change?

![Reposts](q3_reposts.png)

732 of 4,559 adverts (16%) repeat the text of an earlier advert (at least 80% of the same words and word pairs).
428 of them also have the same title. The other 304 have a different title: the same job in other words or in
another town, but also different jobs of one company that share a text.

Removing them changes the order of the five most frequent data skills in all adverts (python, sql, aws, llm and azure).
Among the 15 most frequent, the share of aws changes most: +0.7 points. The share of adverts that name a data skill goes
from 35% to 37%. Data roles that need a local language
go from 61% to 64% in Germany and from 23% to 27% elsewhere.

**How sure are we?** Sure about the number of near-identical texts: comparing every pair of adverts one by one, without
MinHash, gives the check in `checks.md`. Not sure that each one is "the same job": that depends on the definition, so
`q3_versions.csv` gives every result for both. A job reposted with a rewritten text is not found, and
jobs reposted after more than the few days we cover cannot be found.
