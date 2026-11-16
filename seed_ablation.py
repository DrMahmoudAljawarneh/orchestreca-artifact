"""Seed the deterministic ablation policy set and clear measurement state.

Run inside the core container:

    docker compose exec -T core_engine python seed_ablation.py
"""

import asyncio

from sqlalchemy import delete, select

from policy_engine.database import AsyncSessionLocal, init_db
from policy_engine.models import AuditLogModel, PolicyModel
from ablation_workload import build_policies


async def main() -> None:
    await init_db()
    async with AsyncSessionLocal() as db:
        await db.execute(delete(AuditLogModel))
        await db.execute(delete(PolicyModel))
        await db.commit()

        for spec in build_policies():
            db.add(PolicyModel(**spec))
        await db.commit()

        result = await db.execute(select(PolicyModel).order_by(PolicyModel.priority.desc()))
        policies = list(result.scalars())
        print(f"Seeded {len(policies)} policies:")
        for policy in policies:
            print(f"  priority={policy.priority:>3}  {policy.name:<28}  {policy.id}")


if __name__ == "__main__":
    asyncio.run(main())
