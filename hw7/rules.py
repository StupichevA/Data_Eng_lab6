import re
from html import unescape

GRADES = {
    "lead": r"(?:team|tech)?lead|(?:тим|тех)?лид(?:а|ом|у)?|ведущ(?:ий|его|ему|им|ая)|руководител\w* группы",
    "senior": r"senior|sr|сень?ор\w*|синьор\w*|старш(?:ий|его|ему|им|ая)",
    "middle": r"middle|mid|мидд?л\w*",
    "junior": r"junior|jr|джун\w*|младш(?:ий|его|ему|им|ая)|стажер\w*|trainee|intern|начинающ\w*",
}
FORMATS = {
    "гибрид": r"гибрид\w*|hybrid|смешанн\w* (?:формат|график)\w*|частично удаленн\w*",
    "удалённо": r"удален\w*|удал[е]?нк\w*|дистанционн\w*|remote|из дома|на дому|home office",
    "офис": r"офис(?:е|а|у|ом|ный|ная|ном|ную|ы|ах)?|office|on[- ]?site",
}


def classify(name, description):
    texts = []
    for value in (name, description):
        plain = re.sub(r"<[^>]+>", " ", unescape(value)).casefold().replace("ё", "е")
        texts.append(" ".join(plain.split()))

    def find(patterns, default):
        for text in texts:
            for label, pattern in patterns.items():
                if re.search(rf"\b(?:{pattern})\b", text):
                    return label
        return default

    return find(GRADES, "unknown"), find(FORMATS, "не указано")
