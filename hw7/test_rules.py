import unittest

from rules import classify


class RulesTest(unittest.TestCase):
    def test_examples(self):
        cases = [
            ("Python", "Требуется младший разработчик в офисе", "junior", "офис"),
            ("Разработчик", "Для миддла. Работа из дома", "middle", "удалённо"),
            ("Старший разработчик", "Гибридный формат с днями в офисе", "senior", "гибрид"),
            ("TEAMLEAD", "Удалённая работа", "lead", "удалённо"),
            ("Python", "Django, PostgreSQL, 5 лет опыта", "unknown", "не указано"),
            ("Junior", "Наставник Senior. " + "Python " * 5000 + "<p>Remote</p>",
             "junior", "удалённо"),
            ("Python", "Стажёр&nbsp;на гибриде", "junior", "гибрид"),
            ("Python", "Ищем ведущего разработчика на удалёнке", "lead", "удалённо"),
        ]
        for title, text, grade, work_format in cases:
            with self.subTest(title=title):
                self.assertEqual(classify(title, text), (grade, work_format))


if __name__ == "__main__":
    unittest.main()
