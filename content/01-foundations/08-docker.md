---
title: Docker for data engineers
level: intermediate
minutes: 40
summary: Package a pipeline so it runs the same everywhere, and start a local database beside it with one command.
---

## The problem

Your load script works on your laptop. You copy it to the server and it fails: the server has an older Python. You fix that, and a library is missing. You install the library, and another team's job breaks because it needed the old version.

A new colleague then spends two days setting up a computer from a page of instructions, half of them out of date.

The script is fine. Its **surroundings** are different: the language version, the libraries, the system tools. **Docker** solves this by packing the program together with its surroundings, so the same package runs on a laptop, a server or in the cloud.

## Image and container

Two words matter more than the rest:

- An **image** is the package: a read-only bundle of files with your code, Python, libraries and system tools, plus the command to start.
- A **container** is a running copy of an image. It is an ordinary process on the machine, isolated so that it sees its own files, network and process list.

The image is the recipe and the container is the meal. You can start many containers from one image.

A **virtual machine** also isolates software, but it includes a complete operating system with its own **kernel**, the core that controls the hardware. Containers share the host's kernel, so they are smaller and start in about a second. The price is weaker isolation. On Windows and macOS, Docker Desktop quietly runs a small Linux virtual machine to hold your Linux containers.

```flow
{"title":"From Dockerfile to running job","nodes":[{"id":"df","label":"Dockerfile","col":0,"row":0,"detail":"A text file with the build steps. It lives in Git next to your code."},{"id":"img","label":"Image","col":1,"row":0,"detail":"The finished package, made of layers. It has a name and a tag, such as `orders-load:1.4.0`."},{"id":"reg","label":"Registry","col":2,"row":0,"detail":"A shared store for images: Docker Hub, Amazon ECR, Azure Container Registry or Google Artifact Registry."},{"id":"lap","label":"Container: laptop","col":3,"row":0,"detail":"You test the exact image that will run in production."},{"id":"srv","label":"Container: production","col":3,"row":1,"detail":"The scheduler pulls the same image and runs it. Settings such as the database address are passed in at start."}],"edges":[["df","img","docker build"],["img","reg","docker push"],["reg","lap","docker run"],["reg","srv","docker run"]]}
```

## Writing a Dockerfile

The project has three files: `load.py`, `requirements.txt` (the list of Python libraries) and this `Dockerfile`:

```dockerfile
# Start from an official image with Python installed
FROM python:3.14-slim

# Work in this folder inside the image
WORKDIR /app

# Libraries first: they change rarely
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Our code last: it changes often
COPY load.py .

# Do not run as the all-powerful root user
RUN useradd --create-home --uid 10001 appuser
USER appuser

# What to run when a container starts
CMD ["python", "load.py"]
```

`RUN` executes while the image is being **built**. `CMD` executes when a container **starts**. Confusing the two is a common early mistake.

Build the image and run it:

```bash
docker build -t orders-load:1.0.0 .
docker run --rm -e LOAD_DATE=2026-03-01 orders-load:1.0.0
```

The final `.` tells Docker which folder to build from. `-t` sets the name and tag. `--rm` removes the container when it ends. `-e` passes an environment variable, so one image can serve any date.

## Layers and the cache

Each step that changes files adds a **layer**. When you rebuild, Docker reuses the stored result of every step until it meets one whose input has changed. From there on, it runs everything again.

That is why the libraries come before the code:

```steps
{"title":"You change one line in load.py and rebuild","steps":[{"title":"FROM and WORKDIR","text":"Nothing changed. Reused from the cache."},{"title":"COPY requirements.txt","text":"The file is identical. Reused."},{"title":"RUN pip install","text":"The steps before it were reused, so this slow step is reused as well."},{"title":"COPY load.py","text":"The file changed. This step and all later ones run again. They take moments."},{"title":"If the order were reversed","text":"With `COPY . .` placed before `pip install`, any code change would reinstall every library on every build.","code":"COPY . .\nRUN pip install -r requirements.txt   # runs again each time"}]}
```

Add a `.dockerignore` file so that junk and secrets are not sent to the build:

```text
.git
.env
.venv
data/
__pycache__/
```

## Data must live outside the container

A container's own files disappear when it is removed. That suits code, but not data. There are two ways to keep data:

- A **volume** is storage managed by Docker. Use it for a database's files.
- A **bind mount** connects a folder on your computer to a folder in the container. Use it to share input files or to edit code live.

```bash
# bind mount: the container sees your ./data folder as /data, read-only
docker run --rm -v "$(pwd)/data:/data:ro" orders-load:1.0.0
```

In the cloud, containers usually keep nothing at all. They read from and write to cloud storage and databases.

## Several containers together: Compose

Testing a pipeline needs a database too. **Docker Compose** describes a group of containers in one file, `compose.yaml`:

```yaml
services:
  db:
    image: postgres:18
    environment:
      POSTGRES_USER: shop
      POSTGRES_PASSWORD: local-only-password
      POSTGRES_DB: orders
    ports:
      - "127.0.0.1:5432:5432"
    volumes:
      - db_data:/var/lib/postgresql
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U shop -d orders"]
      interval: 5s
      timeout: 3s
      retries: 10

  load:
    build: .
    environment:
      DB_HOST: db
      LOAD_DATE: "2026-03-01"
    depends_on:
      db:
        condition: service_healthy

volumes:
  db_data:
```

Start everything with `docker compose up --build`. Four details are worth understanding:

- **Containers find each other by service name.** The load job connects to host `db`. Inside a container, `localhost` means that container itself.
- **`ports` is `host:container`.** It lets tools on your laptop reach the database. Writing `127.0.0.1` in front keeps it from being offered to the rest of your network.
- **`depends_on` alone only waits for the container to start**, not for the database to accept connections. The health check and `service_healthy` fix that.
- **The volume path changed in the PostgreSQL 18 image.** It is now `/var/lib/postgresql`. For 17 and older, use `/var/lib/postgresql/data`.

Older guides begin the file with a `version:` line. It is obsolete now, and Compose prints a warning if it is present.

## Finding out what went wrong

| Command | Use |
| --- | --- |
| `docker ps -a` | List containers, including stopped ones, with their exit codes |
| `docker logs NAME` | Read what the program printed |
| `docker exec -it NAME bash` | Open a shell in a running container |
| `docker run --rm -it IMAGE bash` | Look around inside an image |
| `docker compose down` | Stop and remove the group; `-v` also deletes its volumes |
| `docker system df` | See how much disk space Docker uses |

A stopped container might show this:

```text
Example output
CONTAINER ID   IMAGE               STATUS                       NAMES
3f1c9a7be210   orders-load:1.0.0   Exited (137) 2 minutes ago   orders-load-1
```

Exit code 137 means the process was forcibly killed. Running out of memory is a common reason, although not the only one.

## In production

- **Use exact tags.** `latest` is only a name, and it can point to a different image tomorrow. Tag your images with a version or a Git commit ID. Base-image tags can move too; teams that need certainty pin the image's **digest**, a fingerprint of its contents, and update it regularly for security fixes.
- **Set memory and CPU limits**, for example `--memory 2g`. One greedy job should not starve its neighbours.
- **Never put secrets in an image.** Values given with `ENV` or `ARG` can be read back from it. Supply secrets when the container starts, from a secrets service. For secrets needed during a build, use Docker's secret mounts.
- **Scan images** for known security problems, and rebuild often.
- **Something must run the containers.** A *container orchestrator* places them on machines and restarts them. **Kubernetes** is the best known. Simpler managed choices are Amazon ECS with Fargate, Azure Container Apps and Google Cloud Run. Airflow can also start a container for each task.

> **Interview:** "Image or container?" An image is the read-only package. A container is a running instance of it, with a thin writable layer that vanishes when the container is removed.

## Common mistakes

- **Connecting to `localhost` from inside a container.** Symptom: `connection refused`, although the database is running. Fix: use the Compose service name, such as `db`.
- **Keeping data in the container.** Symptom: the tables are empty after an upgrade. Fix: use a volume.
- **Copying the code before installing libraries.** Symptom: every build takes minutes. Fix: copy `requirements.txt` and install first.
- **Not pinning library versions.** Symptom: a rebuild months later behaves differently. Fix: write exact versions in `requirements.txt`.
- **Running `docker compose down -v` by habit.** Symptom: the local database is gone. Fix: leave out `-v` unless you want an empty start.

## Practice

```exercise
{"task":"This Dockerfile works but has at least four problems. Find and fix them.\n\n`FROM python:latest`\n`COPY . .`\n`RUN pip install pandas`\n`ENV DB_PASSWORD=secret123`\n`CMD python load.py`","hint":"Think about repeatable builds, the cache, secrets, and which user the program runs as.","solution":"FROM python:3.14-slim\nWORKDIR /app\nCOPY requirements.txt .\nRUN pip install --no-cache-dir -r requirements.txt\nCOPY load.py .\nRUN useradd --create-home --uid 10001 appuser\nUSER appuser\nCMD [\"python\", \"load.py\"]\n\n# Fixed: a moving tag, libraries reinstalled on every code change,\n# an unpinned pandas (now pinned in requirements.txt), a password stored\n# in the image, and running as root.\n# The password is given at run time by a secrets service.","lang":"dockerfile"}
```

```exercise
{"task":"The `load` container starts, prints `could not connect to server: connection refused` for host `localhost`, and exits. The database container is healthy. What is wrong, and what is the fix?","hint":"Whose `localhost` is it?","solution":"Inside the load container, localhost is the load container itself, where no database is running.\nFix: connect to host 'db', the service name in compose.yaml, on port 5432.\nBetter: read the host from an environment variable (DB_HOST), so the same image works in test and production.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"What is the relationship between an image and a container?","options":["An image is a running container","They are two names for the same thing","A container is a running instance of an image"],"answer":2,"why":"The image is the read-only package. Starting it creates a container, and one image can start many."},{"q":"Why copy `requirements.txt` and install before copying the code?","options":["So code changes do not cause the libraries to be installed again","Because pip needs an empty folder","To make the program run faster"],"answer":0,"why":"Docker reuses steps until an input changes. It speeds up building, not the running program."},{"q":"In Compose, how does the `load` service reach the `db` service?","options":["At `localhost:5432`","At the host name `db`","Only through the internet"],"answer":1,"why":"Compose puts services on a shared network where the service name works as a host name. `localhost` is tempting because it works from your laptop, but not between containers."},{"q":"A database container has no volume. You remove the container and create a new one. What happens to the data?","options":["It is copied across","It moves into the image","It is saved in the registry","It is lost"],"answer":3,"why":"The writable layer belongs to that one container. Images never receive data from running containers unless you deliberately make one."},{"q":"Where should a production database password come from?","options":["An `ENV` line in the Dockerfile","A secrets service, when the container starts","A build argument"],"answer":1,"why":"`ENV` and build arguments can both be recovered from the image, so anyone who can pull it could read them."}]
```

```cards
[{"q":"What is a Docker image?","a":"A read-only package with a program, its libraries and system files, and the command to start."},{"q":"Container versus virtual machine?","a":"Containers share the host's kernel and are light. A virtual machine has its own full operating system and stronger isolation."},{"q":"`RUN` versus `CMD`?","a":"`RUN` executes during the build. `CMD` is the default command when a container starts."},{"q":"Volume versus bind mount?","a":"A volume is managed by Docker. A bind mount connects a folder on the host."},{"q":"What is a registry?","a":"A shared store for images, such as Docker Hub or Amazon ECR."},{"q":"Why avoid the `latest` tag in production?","a":"It can point to a different image at any time, so runs are not repeatable."},{"q":"What does `docker logs NAME` show?","a":"What the program in the container printed."},{"q":"What does `condition: service_healthy` do?","a":"It makes Compose wait until the other service passes its health check."}]
```

## Sources

- [Docker: What is a container?](https://docs.docker.com/get-started/docker-concepts/the-basics/what-is-a-container/)
- [Docker: Building best practices](https://docs.docker.com/build/building/best-practices/)
- [Docker: Control startup order in Compose](https://docs.docker.com/compose/how-tos/startup-order/)
- [Docker: Build secrets](https://docs.docker.com/build/building/secrets/)
- [Docker: Volumes](https://docs.docker.com/engine/storage/volumes/)
- [Docker Hub: Official PostgreSQL image](https://hub.docker.com/_/postgres)
