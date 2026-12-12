<!-- written by src/check_answers.py: run the script again, do not edit -->
# Independent checks of the results

- **Reposts.** All 10,389,961 pairs compared one by one: 5,327 pairs and 732 reposts. MinHash: 5,327 pairs and 732 reposts. MinHash missed 0 reposts and invented 0.

- **Skills.** Adverts that name a skill, counted by Spark and counted again in the raw pages (4,561 adverts). Names that are also ordinary words (tableau, snowflake, excel) count only with a capital letter in mid-sentence in Spark, so a lower number is expected.

| Skill | Spark | Raw pages | Difference |
|---|---|---|---|
| python | 711 | 712 | -0.1% |
| sql | 355 | 360 | -1.4% |
| aws | 317 | 322 | -1.6% |
| power bi | 69 | 65 | +6.2% |
| databricks | 99 | 99 | +0.0% |
| machine learning | 221 | 221 | +0.0% |
| tableau | 57 | 63 | -9.5% |
| snowflake | 77 | 88 | -12.5% |
| excel | 216 | 265 | -18.5% |

- **Shares.** 328 shares (skill and day) computed twice, in pandas and with Spark: largest difference 0.000000.

- **Samples read by hand.**
    - `data_roles.csv`, really_a_data_role: not read yet
    - `data_roles.csv`, experience_right: not read yet
    - `data_roles.csv`, languages_really_asked: not read yet
    - `data_roles.csv`, skills_right: not read yet
    - `reposts_other_title.csv`, same_job: not read yet
