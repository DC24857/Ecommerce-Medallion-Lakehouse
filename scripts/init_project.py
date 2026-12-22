#!/usr/bin/env python3
"""
Project initialization script for E-commerce Medallion Lakehouse
Sets up the development environment and validates the setup
"""

import json
import shutil
import subprocess
import sys
import time
from pathlib import Path


def run_command(cmd: list, cwd: Path = None, capture: bool = False) -> subprocess.CompletedProcess:
    """Run a shell command"""
    print(f"$ {' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=cwd, capture_output=capture, text=True, check=False)
    if result.returncode != 0:
        print(f"❌ Command failed: {result.stderr}")
    return result


def check_docker() -> bool:
    """Check if Docker is available"""
    result = run_command(["docker", "--version"], capture=True)
    if result.returncode == 0:
        print(f"✅ Docker: {result.stdout.strip()}")
        return True
    print("❌ Docker not found")
    return False


def check_docker_compose() -> bool:
    """Check if Docker Compose is available"""
    result = run_command(["docker", "compose", "version"], capture=True)
    if result.returncode == 0:
        print(f"✅ Docker Compose: {result.stdout.strip()}")
        return True
    print("❌ Docker Compose not found")
    return False


def check_env_file() -> bool:
    """Check if .env file exists"""
    env_path = Path(".env")
    if env_path.exists():
        print("✅ .env file found")
        return True
    print("⚠️  .env file not found, copying from .env.example")
    shutil.copy(".env.example", ".env")
    print("📝 Please edit .env with your configuration")
    return False


def create_directories():
    """Create necessary directories"""
    dirs = [
        "data/bronze",
        "data/silver",
        "data/gold",
        "airflow/logs",
        "airflow/plugins",
        "airflow/config",
        "dbt/target",
        "dbt/dbt_packages",
    ]
    for d in dirs:
        Path(d).mkdir(parents=True, exist_ok=True)
    print("✅ Directories created")


def install_python_deps():
    """Install Python dependencies"""
    print("📦 Installing Python dependencies...")
    result = run_command([sys.executable, "-m", "pip", "install", "-r", "requirements.txt"])
    if result.returncode == 0:
        print("✅ Python dependencies installed")
        return True
    return False


def install_pre_commit():
    """Install pre-commit hooks"""
    print("🔧 Installing pre-commit hooks...")
    result = run_command([sys.executable, "-m", "pip", "install", "pre-commit"])
    if result.returncode == 0:
        result = run_command(["pre-commit", "install"])
        if result.returncode == 0:
            print("✅ Pre-commit hooks installed")
            return True
    return False


def start_services():
    """Start Docker services"""
    print("🚀 Starting Docker services...")
    result = run_command(["docker", "compose", "up", "-d"])
    if result.returncode == 0:
        print("✅ Services started")
        return True
    return False


def wait_for_services():
    """Wait for services to be healthy"""
    print("⏳ Waiting for services to be healthy...")
    for i in range(30):
        result = run_command(["docker", "compose", "ps", "--format", "json"], capture=True)
        if result.returncode == 0:
            try:
                services = [json.loads(line) for line in result.stdout.strip().split("\n") if line]
                all_healthy = all(
                    s.get("Health", "").startswith("healthy") or s.get("State") == "running"
                    for s in services
                )
                if all_healthy and len(services) >= 3:
                    print("✅ All services healthy")
                    return True
            except Exception:
                pass
        time.sleep(2)
        print(f"  Waiting... ({i + 1}/30)")
    print("⚠️  Services may not be fully ready yet")
    return False


def generate_sample_data():
    """Generate sample Bronze data"""
    print("📊 Generating sample Bronze data...")
    result = run_command(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "airflow-webserver",
            "python",
            "/opt/airflow/scripts/generate_bronze_data.py",
        ]
    )
    if result.returncode == 0:
        print("✅ Sample data generated")
        return True
    return False


def run_dbt():
    """Run dbt transformations"""
    print("🔄 Running dbt transformations...")
    # Install deps
    run_command(["docker", "compose", "exec", "-T", "dbt", "dbt", "deps"])
    # Run models
    result = run_command(["docker", "compose", "exec", "-T", "dbt", "dbt", "run"])
    if result.returncode == 0:
        print("✅ dbt models executed")
        return True
    return False


def run_tests():
    """Run tests"""
    print("🧪 Running tests...")
    result = run_command(["docker", "compose", "exec", "-T", "dbt", "dbt", "test"])
    if result.returncode == 0:
        print("✅ All tests passed")
        return True
    return False


def print_summary():
    """Print setup summary"""
    print("""
╔══════════════════════════════════════════════════════════════╗
║         E-commerce Medallion Lakehouse - Setup Complete      ║
╠══════════════════════════════════════════════════════════════╣
║  Access Points:                                              ║
║  • Airflow UI:     http://localhost:8080 (admin/admin)      ║
║  • PostgreSQL:     localhost:5432 (airflow/airflow)         ║
║  • Database:       ecommerce_dw                              ║
║                                                              ║
║  Next Steps:                                                 ║
║  1. Open Airflow UI and trigger 'master_medallion_pipeline' ║
║  2. Or run individual DAGs:                                 ║
║     - bronze_data_generation                                ║
║     - silver_gold_dbt_transform                             ║
║  3. Query Gold layer:                                       ║
║     docker compose exec postgres psql -U airflow -d ecommerce_dw -c "SELECT * FROM gold.fact_order_items LIMIT 10;" ║
║  4. Generate dbt docs:                                      ║
║     make dbt-docs                                           ║
║                                                              ║
║  Useful Commands:                                            ║
║  • make up          - Start services                        ║
║  • make down        - Stop services                         ║
║  • make logs        - View logs                             ║
║  • make dbt-run     - Run dbt models                        ║
║  • make dbt-test    - Run dbt tests                         ║
║  • make generate-data - Regenerate Bronze data              ║
╚══════════════════════════════════════════════════════════════╝
""")


def main():
    print("🏗️  Initializing E-commerce Medallion Lakehouse...")
    print("=" * 60)

    # Checks
    if not check_docker():
        sys.exit(1)
    if not check_docker_compose():
        sys.exit(1)

    check_env_file()
    create_directories()

    # Install dependencies
    install_python_deps()
    install_pre_commit()

    # Start services
    if not start_services():
        print("❌ Failed to start services")
        sys.exit(1)

    if not wait_for_services():
        print("⚠️  Services may need more time")

    # Generate data and run dbt
    generate_sample_data()
    run_dbt()
    run_tests()

    print_summary()


if __name__ == "__main__":
    main()
