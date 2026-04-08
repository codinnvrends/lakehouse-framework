"""
setup.py — lakehouse_utils pip-installable package.

Install locally:
    pip install -e libs/

Install in Databricks cluster init script:
    pip install /dbfs/shared/libs/lakehouse_utils-1.0.0-py3-none-any.whl

Install via Azure DevOps artifact feed:
    pip install lakehouse_utils --index-url https://<feed-url>/pypi/simple/
"""

from setuptools import setup, find_packages

setup(
    name="lakehouse_utils",
    version="1.0.0",
    description="Shared framework library for the Azure Databricks Lakehouse",
    packages=find_packages(),
    python_requires=">=3.9",
    install_requires=[
        "pyspark>=3.4.0",
        "delta-spark>=2.4.0",
        "pyyaml>=6.0",
    ],
    extras_require={
        "dev": [
            "pytest>=7.0",
            "pytest-mock>=3.0",
            "chispa>=0.9",       # DataFrame equality assertions for PySpark tests
        ]
    },
    classifiers=[
        "Programming Language :: Python :: 3",
        "Operating System :: OS Independent",
    ],
)
