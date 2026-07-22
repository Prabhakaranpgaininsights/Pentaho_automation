import os
from pathlib import Path
from dotenv import load_dotenv


BASE_DIR = Path(__file__).resolve().parent.parent
print("BASE_DIR:", BASE_DIR)
print("ENV PATH:", BASE_DIR / ".env")
loaded=load_dotenv(BASE_DIR / ".env")
print(loaded)
ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY")
ANTHROPIC_MODEL   = os.getenv("ANTHROPIC_MODEL")
ANTHROPIC_maxTokens  = os.getenv("ANTHROPIC_maxTokens")
ANTHROPIC_timeout   = os.getenv("ANTHROPIC_timeout")

print(ANTHROPIC_API_KEY,ANTHROPIC_MODEL,ANTHROPIC_maxTokens,ANTHROPIC_timeout)

