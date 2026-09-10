from __future__ import annotations

from sqlalchemy import (
    BigInteger,
    Boolean,
    ForeignKey,
    Integer,
    MetaData,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    mapped_column,
    relationship,
)


class Model(DeclarativeBase):
    metadata = MetaData(
        naming_convention={
            "ix": "ix_%(column_0_label)s",
            "uq": "uq_%(table_name)s_%(column_0_name)s",
            "ck": "ck_%(table_name)s_%(constraint_name)s",
            "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
            "pk": "pk_%(table_name)s",
        }
    )


class Author(Model):
    __tablename__ = "authors"

    steamid: Mapped[str] = mapped_column(String(17), primary_key=True)
    personaname: Mapped[str | None] = mapped_column(String(128), nullable=True)
    profile_url: Mapped[str | None] = mapped_column(String(512), nullable=True)
    avatar: Mapped[str | None] = mapped_column(String(40), nullable=True)
    num_games_owned: Mapped[int | None] = mapped_column(Integer, nullable=True)
    num_reviews: Mapped[int | None] = mapped_column(Integer, nullable=True)

    reviews: Mapped[list[Review]] = relationship(
        back_populates="author",
    )


class Game(Model):
    __tablename__ = "games"

    appid: Mapped[int] = mapped_column(Integer, primary_key=True)

    reviews: Mapped[list[Review]] = relationship(
        back_populates="game",
    )


class Review(Model):
    __tablename__ = "reviews"

    recommendationid: Mapped[str] = mapped_column(String(32), primary_key=True)
    steamid: Mapped[str] = mapped_column(
        String(17),
        ForeignKey("authors.steamid"),
        index=True,
    )
    appid: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("games.appid"),
        index=True,
    )

    author: Mapped[Author] = relationship(
        back_populates="reviews",
    )
    game: Mapped[Game] = relationship(
        back_populates="reviews",
    )

    # author-specific data returned for the reviewed app
    playtime_forever: Mapped[int | None] = mapped_column(Integer, nullable=True)
    playtime_last_two_weeks: Mapped[int | None] = mapped_column(Integer, nullable=True)
    playtime_at_review: Mapped[int | None] = mapped_column(Integer, nullable=True)
    last_played: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    deck_playtime_at_review: Mapped[int | None] = mapped_column(Integer, nullable=True)

    language: Mapped[str | None] = mapped_column(String(20), nullable=True)
    review: Mapped[str | None] = mapped_column(Text, nullable=True)
    timestamp_created: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    timestamp_updated: Mapped[int | None] = mapped_column(BigInteger, nullable=True)

    voted_up: Mapped[bool] = mapped_column(Boolean)
    votes_up: Mapped[int | None] = mapped_column(Integer, nullable=True)
    votes_funny: Mapped[int | None] = mapped_column(Integer, nullable=True)
    weighted_vote_score: Mapped[str | None] = mapped_column(String(32), nullable=True)
    comment_count: Mapped[int | None] = mapped_column(Integer, nullable=True)

    steam_purchase: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    received_for_free: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    refunded: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    written_during_early_access: Mapped[bool | None] = mapped_column(
        Boolean, nullable=True
    )
    primarily_steam_deck: Mapped[bool | None] = mapped_column(Boolean, nullable=True)

    developer_response: Mapped[str | None] = mapped_column(Text, nullable=True)
    timestamp_dev_responded: Mapped[int | None] = mapped_column(
        BigInteger,
        nullable=True,
    )

    app_release_date: Mapped[str | None] = mapped_column(String(32), nullable=True)

    hardware: Mapped[Hardware | None] = relationship(
        back_populates="review",
        uselist=False,
        cascade="all, delete-orphan",
    )

    reactions: Mapped[list[Reaction]] = relationship(
        back_populates="review",
        cascade="all, delete-orphan",
    )


class Hardware(Model):
    __tablename__ = "hardwares"

    recommendationid: Mapped[str] = mapped_column(
        String(32),
        ForeignKey("reviews.recommendationid"),
        primary_key=True,
    )

    review: Mapped[Review] = relationship(
        back_populates="hardware",
    )

    manufacturer: Mapped[str | None] = mapped_column(String(255), nullable=True)
    model: Mapped[str | None] = mapped_column(String(255), nullable=True)
    dx_video_card: Mapped[str | None] = mapped_column(String(255), nullable=True)
    dx_vendorid: Mapped[int | None] = mapped_column(Integer, nullable=True)
    dx_deviceid: Mapped[int | None] = mapped_column(Integer, nullable=True)
    num_gpu: Mapped[int | None] = mapped_column(SmallInteger, nullable=True)
    system_ram: Mapped[str | None] = mapped_column(String(32), nullable=True)
    os: Mapped[str | None] = mapped_column(String(128), nullable=True)
    cpu_vendor: Mapped[str | None] = mapped_column(String(128), nullable=True)
    cpu_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    gaming_device_type: Mapped[int | None] = mapped_column(SmallInteger, nullable=True)
    dx_driver_version: Mapped[str | None] = mapped_column(String(128), nullable=True)
    adapter_description: Mapped[str | None] = mapped_column(String(255), nullable=True)
    driver_version: Mapped[str | None] = mapped_column(String(128), nullable=True)
    driver_date: Mapped[str | None] = mapped_column(String(32), nullable=True)
    vram_size: Mapped[int | None] = mapped_column(Integer, nullable=True)
    screen_width: Mapped[int | None] = mapped_column(Integer, nullable=True)
    screen_height: Mapped[int | None] = mapped_column(Integer, nullable=True)


class Reaction(Model):
    __tablename__ = "reactions"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    recommendationid: Mapped[str] = mapped_column(
        String(32),
        ForeignKey("reviews.recommendationid"),
        index=True,
    )
    reaction_type: Mapped[int | None] = mapped_column(Integer, nullable=True)
    count: Mapped[int | None] = mapped_column(Integer, nullable=True)

    review: Mapped[Review] = relationship(
        back_populates="reactions",
    )

    __table_args__ = (
        UniqueConstraint(
            "recommendationid",
            "reaction_type",
            name="uq_reactions_recommendationid_reaction_type",
        ),
    )
