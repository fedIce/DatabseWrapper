
```markdown
# 🐘 DatabaseWrapper (PostgreSQL for Python)

A lightweight Python wrapper class for PostgreSQL built on top of `psycopg2`. 

This project abstracts away raw SQL syntax for standard CRUD operations, allowing developers to interact with the database using clean, intuitive class subroutines in a single line of code.

## 📖 The Problem
Writing raw SQL strings in Python can lead to messy code, SQL injection vulnerabilities, and repetitive boilerplate. While full ORMs (like SQLAlchemy or Django ORM) exist, they can sometimes be too heavy or complex for lightweight scripts and microservices.

## 💡 The Solution
**DatabaseWrapper** provides a middle ground. It maps Python classes to database tables and methods to SQL queries, offering the speed of raw `psycopg2` with the clean syntax of object-oriented programming.

### Before (Raw psycopg2):
```python
import psycopg2
conn = psycopg2.connect("dbname=test user=postgres password=secret")
cur = conn.cursor()
cur.execute("INSERT INTO users (name, email) VALUES (%s, %s)", ("John", "john@example.com"))
conn.commit()
```

### After (DatabaseWrapper):
```python
from app.Users.user import User

user = User(name="John", email="john@example.com")
user.save() # Handled in one line
```

## 🏗️ Architecture

The project is structured to separate core database logic from specific use cases:

*   **`/core/Database`**: Contains the core mapping and connection logic.
*   **`/core/Database/Interface`**: Objects that interface between the core engine and the use-case classes.
*   **`/app/Users`**: An example implementation of a User model showing how to map a specific table.
*   **`/app/Users/test.py`**: Runnable examples of how to use the wrapper.
*   **`errors.py` & `helper.py`**: Custom error handling and utility functions.

## 🚀 Quick Start

### Prerequisites
*   Python 3.8+
*   PostgreSQL installed and running
*   `psycopg2` installed (`pip install psycopg2`)

### Example Usage
Check out the `/app/Users/test.py` file for a full working example of how to instantiate the interface, create records, and query data.

```bash
python run.py
```

## 🛠️ Tech Stack
*   **Language:** Python
*   **Database Driver:** psycopg2
*   **Database:** PostgreSQL

## 🤝 Contributing
This was originally built as a lightweight abstraction tool. If you have ideas for expanding it (e.g., adding support for complex joins, migrations, or connection pooling), feel free to open a PR!

## 👨‍💻 Author
**Amadi Chinonso Freedom**
*   LinkedIn: [linkedin.com/in/amadi-chinomso](https://www.linkedin.com/in/amadi-chinomso)
*   GitHub: [github.com/fedIce](https://github.com/fedIce)

*Happy Hacking! ;)*
```

