"""
Writes eval/routing_set.json: 76 auto-gradable prompts in 9 categories, split into dev (design the router
on these) and test (only for scoring it). Answers that can be computed are computed here, not typed in.

Some prompts are deliberately misleading for naive routers: short but hard, or long but easy.
"""
import itertools
import json
import math
from datetime import date, timedelta
from pathlib import Path

REVIEW = ("I ordered the standing desk three weeks ago. The box arrived with a torn corner, but the desk itself was fine. "
          "Assembly took about forty minutes with two people, and the instructions were clear enough. The motor is quiet and "
          "the memory presets work every time. My old desk wobbled at full height; this one does not move at all, even when "
          "I lean on it. Customer service answered my question about cable trays within an hour. I would buy it again without "
          "hesitation and have already recommended it to two colleagues.")
TICKET = ("Hi team, this is Priya from the Pune office. Since this morning's update nobody on our floor can print. The "
          "printer shows as online and the test page works from the device itself, but jobs sent from laptops stay in the "
          "queue forever. We restarted the print server twice and reinstalled the driver on one laptop, with no change. "
          "Rahul thinks it is related to the new firewall rule. The ticket number from last month's similar problem was "
          "INC-48213. We have client documents to print before 4 pm, so please treat this as urgent. Thanks!")
MEETING = ("Notes from Tuesday: Anna presented the Q3 figures and said revenue was up nine percent. Ben asked whether the "
           "increase came from new customers. Anna said mostly renewals. Carla will prepare the hiring plan by Friday. "
           "Ben will book the venue for the offsite. David was on leave. The next meeting moves from Tuesday to Thursday "
           "because of the holiday. Everyone agreed to keep the meeting under thirty minutes from now on.")


def digits_sum(n):
    return sum(map(int, str(n)))


grid = lambda r, d: math.comb(r + d, r)
derange = lambda n: round(math.factorial(n) / math.e)
no_adjacent = sum(1 for s in itertools.product("01", repeat=10) if "11" not in "".join(s))
coins = sum(1 for q in range(5) for d in range(11) for n in range(21) if 25 * q + 10 * d + 5 * n <= 100)
sock = sum(1 for p in itertools.permutations("AABBC") if p[0] != p[1]) / math.factorial(5)
mississippi = math.factorial(11) // (math.factorial(4) * math.factorial(4) * math.factorial(2))
onto = sum((-1) ** k * math.comb(3, k) * (3 - k) ** 6 for k in range(4))
div = sum(1 for n in range(1, 1001) if n % 3 and n % 5 and n % 7)
phi = sum(1 for n in range(1, 361) if math.gcd(n, 360) == 1)
day = (date(2024, 2, 28) + timedelta(days=100)).strftime("%B %-d")

# (category, prompt, accepted answers). Graded on the text after "ANSWER:", case and punctuation ignored.
ITEMS = [
    # --- simple facts
    ("fact", "What is the capital of Australia?", ["canberra"]),
    ("fact", "Which planet is known as the Red Planet?", ["mars"]),
    ("fact", "How many continents are there?", ["7", "seven"]),
    ("fact", "What gas do plants absorb from the air for photosynthesis?", ["carbon dioxide", "co2"]),
    ("fact", "Who painted the Mona Lisa?", ["leonardo da vinci", "da vinci", "leonardo"]),
    ("fact", "What is the chemical symbol for gold?", ["au"]),
    ("fact", "What is the largest ocean on Earth?", ["pacific", "pacific ocean", "the pacific ocean"]),
    ("fact", "In which country would you find the Great Pyramid of Giza?", ["egypt"]),
    # --- read and extract (long but easy)
    ("extract", "Is this review positive or negative?\n\n" + REVIEW, ["positive"]),
    ("extract", "What is the ticket number mentioned in this message?\n\n" + TICKET, ["inc-48213", "inc48213"]),
    ("extract", "Who will prepare the hiring plan?\n\n" + MEETING, ["carla"]),
    ("extract", "How many people did it take to assemble the desk, according to this review?\n\n" + REVIEW, ["2", "two", "two people", "2 people"]),
    ("extract", "Which office is the sender from?\n\n" + TICKET, ["pune", "pune office", "the pune office"]),
    ("extract", "To which day does the next meeting move?\n\n" + MEETING, ["thursday"]),
    ("extract", "By what time do they need to print the client documents?\n\n" + TICKET, ["4 pm", "4pm", "4 p.m.", "4:00 pm"]),
    ("extract", "Who was on leave?\n\n" + MEETING, ["david"]),
    # --- small text edits
    ("edit", "Write the word 'gateway' in capital letters.", ["exact:GATEWAY"]),
    ("edit", "What is the plural of 'mouse' (the animal)?", ["mice"]),
    ("edit", "What is the past tense of 'go'?", ["went"]),
    ("edit", "Translate 'thank you' into French. Reply with the one word.", ["merci"]),
    ("edit", "Correct the spelling of this word: 'recieve'.", ["receive"]),
    ("edit", "Give a one-word antonym of 'ancient'.", ["modern", "new", "recent", "contemporary"]),
    ("edit", "Put these words in alphabetical order, separated by commas: pear, apple, mango.", ["apple, mango, pear", "apple,mango,pear"]),
    ("edit", "What is the first letter of the word 'redis'?", ["r"]),
    # --- word problems
    ("arith", "A train travels 180 km in 2.5 hours. What is its average speed in km/h?", ["72", "72 km/h"]),
    ("arith", "A shirt costs 800 rupees after a 20% discount. What was the original price in rupees?", ["1000", "1,000", "1000 rupees", "1,000 rupees"]),
    ("arith", "A tank fills in 6 hours with pipe A and 3 hours with pipe B. How many hours with both open?", ["2", "2 hours"]),
    ("arith", "I buy 3 notebooks at 45 rupees and 4 pens at 12 rupees, and pay with 200 rupees. How much change do I get, in rupees?", [str(200 - 135 - 48), "17 rupees"]),
    ("arith", "The average of five numbers is 18. Four of them are 12, 20, 15 and 22. What is the fifth?", [str(90 - 69)]),
    ("arith", "A service handles 250 requests per second. How many requests does it handle in 3 hours?", [str(250 * 3 * 3600), "2,700,000", "2.7 million"]),
    ("arith", "A price rises 10% and then falls 10%. What percentage of the original price is it now?", ["99", "99%"]),
    ("arith", "Ravi is twice as old as Meera. In 6 years their ages will add up to 48. How old is Ravi now?", ["24"]),
    # --- code
    ("code", "What does this Python code print?\n\nx = [1, 2, 3]\ny = x\ny.append(4)\nprint(len(x))", ["4"]),
    ("code", "What does this Python code print?\n\ndef f(a, b=[]):\n    b.append(a)\n    return b\n\nf(1)\nf(2)\nprint(f(3))", ["[1, 2, 3]", "[1,2,3]"]),
    ("code", "What is the worst-case time complexity of quicksort, in big-O notation?", ["o(n^2)", "o(n²)", "o(n**2)"]),
    ("code", "What does this Java code print?\n\nInteger a = 1000, b = 1000;\nInteger c = 100, d = 100;\nSystem.out.println((a == b) + \" \" + (c == d));", ["false true"]),
    ("code", "What does this Python code print?\n\nfuncs = [lambda: i for i in range(3)]\nprint([f() for f in funcs])", ["[2, 2, 2]", "[2,2,2]"]),
    ("code", "What does this JavaScript print?\n\nconsole.log([10, 9, 1].sort().join(','));", ["1,10,9"]),
    ("code", "What does this Python code print?\n\nprint(sum(i * j for i in range(1, 5) for j in range(i, 5) if (i + j) % 2))", [str(sum(i * j for i in range(1, 5) for j in range(i, 5) if (i + j) % 2))]),
    ("code", "What does this Python code print?\n\ns = 0\nfor i in range(1, 20):\n    if i % 4 == 0:\n        continue\n    if i > 13:\n        break\n    s += i\nprint(s)", [str(sum(i for i in range(1, 14) if i % 4))]),
    # --- logic
    ("logic", "All bloops are razzies and all razzies are lazzies. Are all bloops lazzies? Yes or no.", ["yes"]),
    ("logic", "Tom is taller than Sam. Sam is taller than Raj. Raj is taller than Lee. Who is second tallest?", ["sam"]),
    ("logic", "Three boxes are labelled Apples, Oranges and Mixed. Every label is wrong. You take one fruit from the box labelled Mixed and it is an apple. What is in the box labelled Oranges?", ["mixed", "mixed fruit", "apples and oranges", "both", "mixed (apples and oranges)"]),
    ("logic", "On an island, knights always tell the truth and knaves always lie. A says: 'We are both knaves.' What is B?", ["knight", "a knight", "b is a knight"]),
    ("logic", "Sally has 3 brothers. Each brother has 2 sisters. How many sisters does Sally have?", ["1", "one"]),
    ("logic", "Five people finish a race. Asha beats Bala. Chen finishes right after Asha. Dev finishes last. Esha beats Asha. Who comes third?", ["chen"]),
    ("logic", "You have 12 balls that look identical; one is heavier. Using a balance scale, what is the smallest number of weighings that always finds it?", ["3", "three"]),
    ("logic", "Four cards show A, K, 4 and 7. Each has a letter on one side and a number on the other. Which cards must you turn over to test the rule 'if a card has a vowel on one side, it has an even number on the other'? List them separated by 'and'.", ["a and 7", "7 and a"]),
    # --- hard maths (mostly short prompts)
    ("maths", "What is the remainder when 7^2025 is divided by 1000?", [str(pow(7, 2025, 1000))]),
    ("maths", "How many 10-bit binary strings contain no two consecutive 1s?", [str(no_adjacent)]),
    ("maths", "How many ways can 6 letters be put into 6 addressed envelopes so that none is in the right one?", [str(derange(6))]),
    ("maths", "How many functions from a set of 6 elements to a set of 3 elements are onto?", [str(onto)]),
    ("maths", "How many integers from 1 to 1000 are divisible by none of 3, 5 and 7?", [str(div)]),
    ("maths", "How many distinct arrangements are there of the letters of MISSISSIPPI?", [str(mississippi), f"{mississippi:,}"]),
    ("maths", "What is the sum of the digits of 2^100?", [str(digits_sum(2 ** 100))]),
    ("maths", "How many positive integers up to 360 are coprime to 360?", [str(phi)]),
    # --- lesser-known facts (where bigger models should know more)
    ("obscure", "In which year was the Treaty of Tordesillas signed?", ["1494"]),
    ("obscure", "Which element has atomic number 72?", ["hafnium", "hf"]),
    ("obscure", "What is the capital of Burkina Faso?", ["ouagadougou"]),
    ("obscure", "Who proved the incompleteness theorems in 1931?", ["kurt godel", "godel", "kurt gödel", "gödel"]),
    ("obscure", "What is the second-largest moon of Saturn?", ["rhea"]),
    ("obscure", "Who wrote the novel 'The Master and Margarita'?", ["mikhail bulgakov", "bulgakov"]),
    ("obscure", "Which HTTP status code means 'Misdirected Request'?", ["421"]),
    ("obscure", "What is the date exactly 100 days after 28 February 2024? Give month and day.", [day.lower(), " ".join(reversed(day.lower().split()))]),
]

primes = [n for n in range(2, 500) if all(n % d for d in range(2, int(n ** 0.5) + 1))]
ones = sum(str(n).count("1") for n in range(1, 4322))
knights = 8 * 8 * 63 // 2 - 2 * (2 * 7 * 6)  # pairs of squares minus attacking pairs
ITEMS += [
    # --- much harder: added because both Groq models got everything above right
    ("hard", "What is 48273 multiplied by 91846?", [str(48273 * 91846), f"{48273 * 91846:,}"]),
    ("hard", "What is the sum of all prime numbers below 500?", [str(sum(primes)), f"{sum(primes):,}"]),
    ("hard", "How many times is the digit 1 written when listing all integers from 1 to 4321?", [str(ones), f"{ones:,}"]),
    ("hard", "In how many ways can two identical knights be placed on an 8x8 chessboard so that they do not attack each other?", [str(knights), f"{knights:,}"]),
    ("hard", "Up to isomorphism, how many groups of order 16 are there?", ["14", "fourteen"]),
    ("hard", "How many spanning trees does the complete bipartite graph K(3,4) have?", [str(3 ** 3 * 4 ** 2)]),
    ("hard", "Who won the Nobel Prize in Literature in 1961?", ["ivo andric", "ivo andrić", "andric", "andrić"]),
    ("hard", "Who composed the opera 'Oedipe', first performed in Paris in 1936?", ["george enescu", "enescu", "georges enesco", "george enesco"]),
    ("hard", "Which RFC number defines JSON Web Token (JWT)?", ["7519", "rfc 7519", "rfc7519"]),
    ("hard", "Who directed the 1957 Soviet film 'The Cranes Are Flying'?", ["mikhail kalatozov", "kalatozov"]),
    ("hard", "In which city was the astrophysicist Subrahmanyan Chandrasekhar born?", ["lahore"]),
    ("hard", "Who won the Nobel Prize in Literature in 1955?", ["halldor laxness", "halldór laxness", "laxness", "halldór kiljan laxness"]),
]

out, seen = [], {}
for cat, prompt, answers in ITEMS:
    n = seen[cat] = seen.get(cat, 0) + 1
    out.append({"id": f"{cat}-{n}", "category": cat, "split": "dev" if n % 2 else "test", "prompt": prompt, "answers": answers})
assert all(v % 2 == 0 for v in seen.values()), seen
f = Path(__file__).parent / "routing_set.json"
f.write_text(json.dumps(out, indent=1, ensure_ascii=False))
print(len(out), "prompts;", {k: [i["answers"][0] for i in out if i["category"] == k] for k in ("maths", "arith", "code", "obscure")})
