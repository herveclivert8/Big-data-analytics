"""Stage 3, step 0 for Arbeitnow - raw API pages (bronze) -> one clean row per advert.

Called by src/silver_jobs.py. Arbeitnow gives a title, a company, free tags, a place
written by the employer and an HTML text. The rest is worked out here with simple rules
(first version: read a sample by hand before trusting them):

    countries          the country Arbeitnow names at the end of the text; if there is none,
                       from the place ("UK - London", "Zürich"); empty if we cannot tell
    career_categories  from words in the title, or in the tags if the title says nothing
    experience         from the job types and the title
    advert_languages   the language the advert is written in, from its most common words
    is_data_role       from the title
"""
import html

from pyspark.sql import Window
from pyspark.sql import functions as F

# Country -> (ISO code, words in the place that give it away: the country's name in
# several languages, its regions and the cities that are frequent in our data).
COUNTRIES = {
    "Germany": ("DEU", r"germany|deutschland|duitsland|allemagne|bavaria|bayern|hesse|hessen|"
                r"nordrhein-westfalen|north rhine-westphalia|baden-w(ü|ue)rttemberg|berlin|munich|"
                r"m(ü|ue)nchen|hamburg|cologne|k(ö|oe)ln|frankfurt|d(ü|ue)sseldorf|stuttgart|"
                r"leipzig|heidelberg|nuremberg|n(ü|ue)rnberg|dortmund|essen|w(ü|ue)rzburg|"
                r"m(ü|ue)nster|bonn|bremen|bochum|aachen|augsburg|dresden|ulm|mannheim|karlsruhe|"
                r"hannover|hanover|wiesbaden|mainz|potsdam|freiburg|duisburg|kassel|darmstadt|"
                r"regensburg|homeoffice"),
    "United Kingdom": ("GBR", r"united kingdom|verenigd koninkrijk|uk|gb|england|scotland|wales|"
                       r"northern ireland|london|manchester|bristol|edinburgh|leeds|oxford|belfast|"
                       r"cambridge|bath|brighton|cardiff|birmingham|sheffield|glasgow|winnersh"),
    "France": ("FRA", r"france|frankreich|frankrijk|fr|(î|i)le[- ]de[- ]france|paris|bordeaux|"
               r"saint-denis|toulouse|lyon|nantes|marseille|lille|biot|orly|poste (à|a) distance"),
    "Netherlands": ("NLD", r"netherlands|nederland|niederlande|north brabant|north holland|"
                    r"noord-holland|amsterdam|rotterdam|utrecht|delft|schiphol(-rijk)?|the hague|"
                    r"den haag|eindhoven|groningen|maastricht|werken op afstand"),
    "Switzerland": ("CHE", r"switzerland|schweiz|suisse|z(ü|ue|u)rich|lausanne|bern|geneva|"
                    r"gen(è|e)ve|genf|basel|zug|baar|lucerne|luzern|st\. gallen|winterthur|vaud|aarau"),
    "Austria": ("AUT", r"austria|(ö|oe)sterreich|vienna|wien|graz|linz|salzburg"),
    "Belgium": ("BEL", r"belgium|belgi(ë|e|en)|belgique|brussels|antwerp"),
    "Spain": ("ESP", r"spain|spanien|madrid|barcelona"),
    "Italy": ("ITA", r"italy|italien|milan|rome"),
    "Poland": ("POL", r"poland|polen|warsaw|krakow"),
    "Portugal": ("PRT", r"portugal|lisbon"),
    "Ireland": ("IRL", r"(?<!northern )ireland|dublin"),
    "United States": ("USA", r"united states|usa|us|nyc|new york|san francisco|boston"),
    "Canada": ("CAN", r"canada|toronto|vancouver"),
    "Australia": ("AUS", r"australia|sydney|melbourne"),
    "India": ("IND", r"india|bangalore|bengaluru|mumbai"),
}
US_STATE = r",\s*(MA|CA|NY|TX|WA|IL|CO|GA|NC|VA|PA)\b"        # "Cambridge, MA" is not in the UK

# Job families, from words of the title (or of the tags).
CATEGORIES = {
    "Data and AI": r"data|daten\w*|statisti\w*|analytics|machine learning|ml|ai|ki|"
                   r"artificial intelligence|business intelligence|bi",
    "IT and software": r"software\w*|developer|entwickl\w*|devops|backend|frontend|full[- ]?stack|"
                       r"cloud|it|system\w*administrat\w*|security|sap|qa|web|informati\w*",
    "Engineering and production": r"engineer(ing)?|ingenieur\w*|techni(k|cian)\w*|mechani\w*|"
                                  r"elektr\w*|produktion\w*|production|manufacturing|monteur\w*",
    "Sales and business development": r"sales|vertrieb\w*|account (manager|executive)|"
                                      r"business development|commercial\w*|verk(ä|a)uf\w*",
    "Marketing and communications": r"marketing|communications?|kommunikation|content|social media|"
                                    r"pr|brand|seo|growth",
    "Finance and controlling": r"financ\w*|accountant|accounting|controll\w*|buchhalt\w*|tax|"
                               r"steuer\w*|audit\w*|finanz\w*",
    "HR and recruitment": r"hr|human resources|people|recruit\w*|talent|personal\w*",
    "Operations and logistics": r"operations?|logisti\w*|supply chain|purchasing|einkauf\w*|"
                                r"procurement|warehouse|lager\w*",
    "Customer service": r"customer\w*|kunden\w*|support|helpdesk",
    "Product and project management": r"product|project|projekt\w*|program(me)? manager",
    "Health and science": r"medical|clinical|health|pflege\w*|arzt|(ä|ae)rzt\w*|scientist|research\w*|"
                          r"biolog\w*|therap\w*",
}

DATA_ROLE = (r"(?i)\b(data|daten\w*|statisti\w*|analytics|business intelligence|bi|database|"
             r"datenbank\w*|machine learning|ml|"
             r"(business|product|insights?|reporting|quantitative|marketing|research) analyst\w*)\b")
NOT_DATA_ROLE = (r"(?i)\b(data ?cent(er|re)s?|datenschutz\w*|data (protection|privacy|security|entry|annotat\w*|collection)|"
                 r"counsel|account (manager|executive)|sales|vertrieb\w*)\b")

# Very common words that tell the languages apart.
COMMON = {"English": ["the", "and", "of", "with", "for", "you", "we", "our"],
          "German": ["und", "der", "die", "für", "mit", "wir", "sie", "ein"],
          "French": ["et", "les", "des", "pour", "vous", "nous", "une", "dans"],
          "Dutch": ["het", "een", "van", "voor", "wij", "je", "en", "jij"]}

# Personal data written in the text, on top of the rules of silver_jobs.py. A whole line
# goes when it introduces a contact person ("Bei Fragen steht Ihnen Frau X zur Verfügung").
CONTACT_LINE = (r"(?im)^.*\b(steht (ihnen|dir|euch)|stehen (ihnen|dir|euch)|your contact person|"
                r"contact person:|ansprechpartner(in)?\s*:|"
                r"(herrn?|frau|mrs?|ms)\.?\s+(?-i:[A-ZÄÖÜ])[\w-]+).*$")
CONTACT_BLOCK = (r"(?im)^\s*(dein|ihr|your|deine?|ihre?) (kontakt|contact|ansprechpartner(in)?|"
                 r"ansprechperson)\b[^\n]*(\n+[^\n]+){0,2}")
LOCAL_PHONE = r"(?<![\d.,])0\d{2,5}[\s/()-]{1,3}\d[\d\s/-]{4,}\d"
# Arbeitnow ends most texts with "Find Jobs in <country> on Arbeitnow": we read the country,
# then remove the line, which the employer did not write.
FOOTER = r"(?i)find (?:more )?(?:english speaking )?jobs(?: in ([\p{L} ]+?))? on arbeitnow\s*$"


def to_text(body):
    """HTML -> text with one line per paragraph or list item. Arbeitnow sometimes
    escapes the HTML twice (&lt;p&gt;), hence two rounds of unescape."""
    unescape = F.udf(lambda s: html.unescape(html.unescape(s)) if s else s)
    c = F.regexp_replace(unescape(body), r"(?i)</(p|div|li|h\d|ul|ol|tr|td)>|<br\s*/?>", "\n")
    c = F.regexp_replace(c, r"<[^>]+>", "")
    c = F.regexp_replace(c, r"[ ​\t ]+", " ")
    return F.trim(F.regexp_replace(c, r"\s*\n\s*", "\n"))


def matches(text, table):
    """The names of the table whose words appear in the text."""
    return F.array_compact(F.array(*[
        F.when(F.coalesce(text, F.lit("")).rlike(rf"(?iu)(?<!\p{{L}})({rx})(?!\p{{L}})"),
               F.lit(name)) for name, rx in table.items()]))


def build_silver(spark, bronze_folder, remove_personal_data):
    raw = spark.read.json(str(bronze_folder))          # the folder, not a pattern with *
    jobs = raw.select("ingest_date", "collected_at", F.explode("payload.data").alias("j"))

    # one row per advert (slug): the latest copy we collected
    latest = Window.partitionBy("j.slug").orderBy(F.desc("collected_at"))
    jobs = (jobs.withColumn("_rn", F.row_number().over(latest)).filter("_rn = 1"))

    jobs = jobs.withColumn("_text", to_text(F.col("j.description")))
    footer_country = F.regexp_extract("_text", FOOTER, 1)
    text = remove_personal_data(F.regexp_replace("_text", FOOTER, ""))
    for pattern in (CONTACT_BLOCK, CONTACT_LINE, LOCAL_PHONE):
        text = F.regexp_replace(text, pattern, " ")
    text = F.trim(F.regexp_replace(text, r"^\s+|\s+$", ""))

    place = F.col("j.location")
    found = (F.when(F.length(footer_country) > 0, F.array(footer_country))
             .when(place.rlike(US_STATE), F.array(F.lit("United States")))
             .otherwise(matches(place, {name: rx for name, (_, rx) in COUNTRIES.items()})))
    iso = F.create_map(*[F.lit(x) for name, (code, _) in COUNTRIES.items() for x in (name, code)])

    by_title = matches(F.col("j.title"), CATEGORIES)
    by_tags = matches(F.array_join("j.tags", " | "), CATEGORIES)

    title = F.lower("j.title")
    types = F.lower(F.array_join("j.job_types", " | "))
    experience = (
        F.when(types.rlike(r"intern|praktik|student|stage|apprentice|ausbildung|étudiant") |
               title.rlike(r"\bintern(ship)?\b|praktik|werkstudent|working student|\bstage\b|"
                           r"ausbildung|\bazubi|apprentice|alternan"), "Student or intern")
        .when(types.rlike(r"manager|executive|teamleitung|geschäftsleitung|director") |
              title.rlike(r"\b(head of|director|team ?lead|teamleit\w*|chief|vp|lead)\b"),
              "Lead or manager")
        .when(types.rlike(r"senior") | title.rlike(r"\bsenior\b|\bsr\b|\bprincipal\b|\bstaff\b"),
              "Senior")
        .when(types.rlike(r"entry|berufseinstieg|no experience") | title.rlike(r"\bjunior\b|\bgraduate\b|\btrainee\b"),
              "Entry level")
        .when(types.rlike(r"\bmid\b|experienced|berufserfahren|expérimenté"), "Experienced")
        .otherwise("Not stated"))

    # number of very common words of each language; the highest count wins
    words = F.split(F.lower("body"), r"[^\p{L}]+")

    def how_many(common):
        return F.size(F.filter(words, lambda w: w.isin(common)))

    n_words = [F.struct(how_many(v).alias("n"), F.lit(name).alias("name"))
               for name, v in COMMON.items()]
    top = F.array_max(F.array(*n_words))

    # job_id: a number that grows with the date (the repost step keeps the smallest, so the
    # earliest) and stays the same when we rebuild: seconds * 2^30 + a hash of the slug
    job_id = F.col("j.created_at") * F.lit(1 << 30) + F.expr("pmod(xxhash64(j.slug), 1073741824L)")

    df = jobs.select(
        job_id.cast("long").alias("job_id"), F.col("j.slug").alias("slug"),
        F.col("j.title").alias("title"), text.alias("body"),
        F.timestamp_seconds("j.created_at").alias("created"),
        found.alias("countries"), F.transform(found, lambda c: iso[c]).alias("country_iso3"),
        F.array(place).alias("cities"), F.col("j.remote").alias("remote"),
        F.array("j.company_name").alias("organisations"), F.col("j.tags").alias("tags"),
        F.col("j.job_types").alias("job_types"),
        F.when(F.size(by_title) > 0, by_title).when(F.size(by_tags) > 0, by_tags)
         .otherwise(F.array(F.lit("Other"))).alias("career_categories"),
        experience.alias("experience"),
        (F.col("j.title").rlike(DATA_ROLE) & ~F.col("j.title").rlike(NOT_DATA_ROLE))
        .alias("is_data_role"),
        F.col("j.url").alias("url"), F.to_timestamp("collected_at").alias("collected_at"),
        F.col("ingest_date").cast("string").alias("ingest_date"))
    return (df
            .withColumn("advert_languages", F.array(F.when(top["n"] >= 5, top["name"])
                                                    .otherwise("Unknown")))
            # the API only lists adverts that are still open on the day we call it
            .withColumn("is_open", F.lit(True))
            .withColumn("period", F.date_format("created", "yyyy-MM-dd")))
