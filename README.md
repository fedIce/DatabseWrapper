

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

## 🚀 Example Usage

Here is how you can use the wrapper to handle standard database operations in your application. 

### 1. Setup & Creating a Record (Create)
Instead of writing out `INSERT INTO` statements, you simply instantiate the object and call a method.

```python
from app.Users.user import User

# Create a new user instance
new_user = User(
    first_name="Chinonso", 
    last_name="Amadi", 
    email="freedom@example.com"
)
```

# Save to database in one line
```python
new_user.save() 
print(f"User created with ID: {new_user.id}")
```
2. Querying Data (Read)
Retrieve data using clean class methods instead of writing ```python SELECT * FROM ... WHERE ....```

```python
from app.Users.user import User
```

# Find a specific user by ID
```python
user = User.get_by_id(1)
print(f"Found user: {user.first_name} {user.last_name}")
```
# Find a user by email
```python
user_by_email = User.get_by_email("freedom@example.com")
```

# Get all users (returns a list of User objects)
```python
all_users = User.all()
for u in all_users:
    print(u.email)
```
3. Updating a Record (Update)
Modify the object's attributes and call .save() again. The wrapper intelligently handles whether it needs to run an UPDATE or an INSERT.

```python
from app.Users.user import User

user = User.get_by_id(1)
```

# Change an attribute
```python
user.last_name = "Amadi-Freedom"
```

# Save changes to the database
```python
user.save() 
print("User updated successfully.")
4. Deleting a Record (Delete)
Remove records cleanly without writing DELETE FROM queries.
```

```python
from app.Users.user import User
user = User.get_by_id(1)


if user:
    user.delete()
    print("User removed from the database.")
```

5. Custom Queries (If you still need raw SQL)
If you need to run a complex join or a custom query, you can still access the raw database interface.

```python
from core.Database.Interface import DatabaseInterface

db = DatabaseInterface()
results = db.execute_raw("SELECT COUNT(*) FROM users WHERE active = %s", (True,))
print(f"Total active users: {results[0][0]}")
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
