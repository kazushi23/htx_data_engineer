from setuptools import setup, find_packages

setup(
    name="htx-spark-jobs",
    version="1.0.0",
    packages=find_packages(where="src"),
    package_dir={"": "src"},
    install_requires=[
        "pyspark>=3.5.0",
        "pyyaml>=6.0",
        "python-dotenv>=1.0.0"
    ],
)
