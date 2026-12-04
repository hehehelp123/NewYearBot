import asyncio
import html
import json
import logging
import re
from datetime import datetime

from aiogram import Bot, Dispatcher
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.types import BufferedInputFile, InlineKeyboardButton, ReplyKeyboardMarkup, KeyboardButton
from aiogram.utils.keyboard import InlineKeyboardBuilder
from aiokafka import AIOKafkaConsumer
from aiogram.exceptions import TelegramBadRequest

from app.middlewares.access_middleware import update_allowed_users
from app.core.config import settings
from app.services.storage_service import storage_service
from app.middlewares.access_middleware import update_allowed_users

from app.handlers.wishlist import build_wishlist_page, build_booked_item_page
from app.bot.states import (
    WishlistBrowser,
    UserRemoval,
    AllWishlistsBrowser,
    WishlistAddManual,
    BookedItemsBrowser
)
from app.bot.utils import escape_markdown, get_root_items, load_schema
from app.bot.keyboards import build_menu_keyboard
from app.bot.constants import (CLOSE_WISHLIST_BUTTON, CLOSE_BOOKED_BUTTON,
                               UPLOAD_MEDIA_BUTTON, VIEW_ALBUMS_BUTTON)

logger = logging.getLogger(__name__)


class KafkaBotConsumer:
    def __init__(self, bot: Bot, dp: Dispatcher, *topics: str):
        self.bot = bot
        self.topics = topics
        self.storage = dp.storage
        self.consumer: AIOKafkaConsumer | None = None
        self._task = None

    async def _send_with_main_menu(self, telegram_id: int, text: str):
        """Сообщение + корневое меню. Нужно там, где мы сбрасываем FSM, а на экране
        осталось подменю (например, «Просмотреть вишлисты» — unfinished-действие):
        без этого видимые кнопки подменю ищутся в корне и бот их «не находит»."""
        ctx = FSMContext(self.storage, key=StorageKey(bot_id=self.bot.id, user_id=telegram_id, chat_id=telegram_id))
        await ctx.clear()
        item_names = await get_root_items(telegram_id)
        item_names.extend([UPLOAD_MEDIA_BUTTON, VIEW_ALBUMS_BUTTON])
        await ctx.update_data(current_node=await load_schema())
        kb = build_menu_keyboard(item_names, add_start=False, add_back_to_welcome=True)
        await self.bot.send_message(telegram_id, text, reply_markup=kb)

    async def start(self):
        loop = asyncio.get_event_loop()
        self.consumer = AIOKafkaConsumer(
            *self.topics,
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            loop=loop,
            group_id="tg_bot_group",
            auto_offset_reset='earliest',
            value_deserializer=lambda v: json.loads(v.decode('utf-8'))
        )
        await self.consumer.start()
        self._task = loop.create_task(self._consume())
        logger.info(f"TG Bot KafkaConsumer запущен для топиков: {self.topics}")

    async def stop(self):
        logger.info("Stopping KafkaBotConsumer...")
        if self._task:
            self._task.cancel()
            try:
                if self._task: await self._task
            except asyncio.CancelledError:
                pass
        if self.consumer:
            await self.consumer.stop()
            logger.info("KafkaBotConsumer stopped.")

    async def _consume(self):
        if not self.consumer: return
        try:
            async for msg in self.consumer:
                logger.info(f"Получено сообщение из топика {msg.topic}: {msg.value}")
                try:
                    if msg.topic == "notification.send":
                        await self._handle_text_message(msg.value)
                    elif msg.topic == "notification.send.document":
                        await self._handle_document_message(msg.value)
                    elif msg.topic == "notification.send.tickets":
                        await self._handle_tickets_list(msg.value)
                    elif msg.topic == "wishlist.view.viewer_success":
                        await self._handle_wishlist_view(msg.value)
                    elif msg.topic == "wishlist.view.owner_success":
                        await self._handle_wishlist_view(msg.value)
                    elif msg.topic in ("wishlist.view.owner_failed",
                                       "wishlist.view.viewer_failed",
                                       "wishlist.view.all_failed",
                                       "wishlist.view.booked_items_failed"):
                        if msg.value.get("telegram_id"):
                            await self.bot.send_message(msg.value["telegram_id"],
                                                        f"❌ Ошибка просмотра: {msg.value.get('reason', 'N/A')}")
                    elif msg.topic == "user.user.allowed":
                        user_id = msg.value.get("user_id")
                        if user_id: update_allowed_users(user_id, allow=True)
                    elif msg.topic == "user.user.disallowed":
                        user_id = msg.value.get("user_id")
                        if user_id: update_allowed_users(user_id, allow=False)
                    elif msg.topic == "user.user.list_response":
                        await self._handle_user_list_response(msg.value)
                    elif msg.topic == "wishlist.view.all_success":
                        await self._handle_all_wishlists_view(msg.value)
                    elif msg.topic == "wishlist.item.deleted_booker_notification":
                        if msg.value.get("telegram_id"):
                            await self.bot.send_message(msg.value.get("telegram_id"),
                                                        f"⚠️ Товар '{msg.value.get('item_name', 'N/A')}', который ты бронировал, был удален владельцем.")
                    elif msg.topic == "wishlist.item.updated_booker_notification":
                        v = msg.value
                        if v.get("telegram_id"):
                            name = v.get("item_name", "N/A")
                            extra = f" (теперь «{v['new_name']}»)" if v.get("new_name") and v.get("new_name") != name else ""
                            await self.bot.send_message(v["telegram_id"],
                                f"✏️ Владелец поменял {v.get('field_label', 'данные')} у подарка «{name}»{extra}, который ты бронировал. Бронь на месте.")
                    elif msg.topic in ("wishlist.item.add_failed", "wishlist.item.book_failed",
                                       "wishlist.item.unbook_failed", "wishlist.item.delete_failed",
                                       "wishlist.item.update_failed"):
                        if msg.value.get("telegram_id"):
                            await self.bot.send_message(msg.value.get("telegram_id"),
                                                        f"❌ Ошибка: {msg.value.get('reason', 'N/A')}")
                    elif msg.topic == "wishlist.item.parse_failed":
                        await self._handle_wishlist_parse_failed(msg.value)
                    elif msg.topic == "wishlist.view.booked_items_success":
                        await self._handle_booked_items_view(msg.value)
                except Exception as e:
                    logger.error(f"Ошибка обработки сообщения из топика {msg.topic}: {e}", exc_info=True)
        except asyncio.CancelledError:
            logger.info("Задача консумера отменена.")
        except Exception as e:
            logger.error(f"Kafka consumer error: {e}", exc_info=True)
        finally:
            logger.info("Цикл консумера завершен.")

    async def _handle_wishlist_parse_failed(self, value: dict):
        telegram_id = value.get("telegram_id")
        source_url = value.get("source_url", "")
        if not telegram_id:
            return
        logger.warning(f"Parse failed for user {telegram_id}, url {source_url}")
        ctx = FSMContext(self.storage, key=StorageKey(bot_id=self.bot.id, user_id=telegram_id, chat_id=telegram_id))
        reason = value.get("reason")
        suggested = value.get("suggested_name")
        header = "Не смог вытащить инфу по ссылке 😥\n" + (f"Причина: {reason}\n" if reason else "")
        if suggested:
            await ctx.set_state(WishlistAddManual.waiting_for_cost)
            await ctx.update_data(manual_add_data={"telegram_id": telegram_id, "item_url": source_url,
                                                   "name": suggested})
            builder = InlineKeyboardBuilder()
            builder.button(text="✏️ Другое название", callback_data="wishlist_manual_rename")
            await self.bot.send_message(telegram_id,
                                        header + f"\nНазвание взял из ссылки:\n«{suggested}»\n\n"
                                        f"Введи примерную цену (или 'пропустить'):",
                                        reply_markup=builder.as_markup(), parse_mode=None)
        else:
            await ctx.set_state(WishlistAddManual.waiting_for_name)
            await ctx.update_data(manual_add_data={"telegram_id": telegram_id, "item_url": source_url})
            await self.bot.send_message(telegram_id,
                                        header + "\nДавай добавим руками, ссылку я сохраню.\nКак назвать подарок?",
                                        parse_mode=None)

    async def _handle_all_wishlists_view(self, value: dict):
        requester_id = value.get("telegram_id")
        owner_ids = value.get("owner_user_ids", [])
        logger.info(f"_handle_all_wishlists_view called for {requester_id}. Received owner_ids: {owner_ids}")

        if not requester_id:
            logger.warning(f"No telegram_id in all_wishlists_view payload: {value}")
            return

        ctx = FSMContext(self.storage, key=StorageKey(bot_id=self.bot.id, user_id=requester_id, chat_id=requester_id))

        if not owner_ids:
            logger.info(f"No owner IDs found for {requester_id}. Sending message and clearing state.")
            await self._send_with_main_menu(requester_id, "Пока никто не создал вишлист.")
            return

        builder = InlineKeyboardBuilder()
        owner_names_map = {}
        processed_ids = set()

        for owner_id in owner_ids:
            try:
                logger.debug(f"Attempting bot.get_chat for owner_id {owner_id}")
                chat = await self.bot.get_chat(owner_id)
                name = chat.username or chat.full_name
                if name:
                    logger.info(f"Got name '{name}' for owner_id {owner_id}")
                    owner_names_map[name] = owner_id
                    processed_ids.add(owner_id)
                else:
                    logger.warning(f"Could not get username or full_name for user {owner_id}")
                    owner_names_map[f"ID: {owner_id}"] = owner_id
                    processed_ids.add(owner_id)

            except Exception as e:
                logger.warning(f"Could not fetch info for user {owner_id}: {e}")
                owner_names_map[f"ID: {owner_id} (ошибка)"] = owner_id
                processed_ids.add(owner_id)

        logger.info(f"Collected owner names/IDs: {len(processed_ids)}")
        if not processed_ids:
            logger.info(
                f"No valid owner names or IDs found (excluding self). Sending message and clearing state for {requester_id}.")
            await self.bot.send_message(requester_id, "Некого смотреть (кроме себя).")
            await ctx.clear()
            return

        for name in sorted(owner_names_map.keys()):
            builder.button(text=name, callback_data=f"all_wishlists_select:{name}")

        builder.adjust(2)
        builder.row(InlineKeyboardButton(text="❌ Закрыть", callback_data="all_wishlists_close"))

        await ctx.set_state(AllWishlistsBrowser.choosing_owner)
        logger.info(f"Setting state to choosing_owner for {requester_id}. Sending keyboard.")
        await self.bot.send_message(requester_id, "Выбери, чей вишлист посмотреть:", reply_markup=builder.as_markup())

    async def _handle_text_message(self, value: dict):
        chat_id = value.get("chat_id")
        text = value.get("text")
        if chat_id and text:
            try:
                await self.bot.send_message(chat_id=chat_id, text=text, parse_mode="MarkdownV2")
            except TelegramBadRequest as e:
                logger.error(f"Failed to send MarkdownV2 message: {e}. Text: {text}")
                try:
                    await self.bot.send_message(chat_id=chat_id, text=value.get("text"))
                except Exception as plain_e:
                    logger.error(f"Failed to send even plain text message: {plain_e}")
            except Exception as e:
                logger.error(f"Failed to send text message: {e}")

    async def _handle_document_message(self, value: dict):
        chat_id = value.get("chat_id")
        storage_key = value.get("storage_key")
        caption = value.get("caption")
        filename = value.get("filename", "document.pdf")
        if not all([chat_id, storage_key]): return
        file_bytes = storage_service.download_file_as_bytes(storage_key)
        if not file_bytes:
            await self.bot.send_message(chat_id, "Не удалось загрузить вложение.")
            return
        document = BufferedInputFile(file_bytes, filename=filename)
        try:
            await self.bot.send_document(chat_id, document, caption=caption, parse_mode="MarkdownV2")
        except TelegramBadRequest as e:
            logger.error(f"Failed to send document with MarkdownV2 caption: {e}. Caption: {caption}")
            try:
                await self.bot.send_document(chat_id, document, caption=value.get("caption"))
            except Exception as plain_e:
                logger.error(f"Failed to send document even with plain text caption: {plain_e}")
        except Exception as e:
            logger.error(f"Failed to send document: {e}")

    async def _handle_tickets_list(self, value: dict):
        chat_id = value.get("telegram_id")
        tickets = value.get("tickets")
        if not chat_id or not isinstance(tickets, list): return
        if not tickets:
            await self.bot.send_message(chat_id, "У вас нет предстоящих поездок.")
            return
        await self.bot.send_message(chat_id, f"Найдены билеты ({len(tickets)} шт.):")
        for ticket in tickets:
            builder = InlineKeyboardBuilder()
            builder.button(text="📄 Скачать PDF", callback_data=f"download_ticket:{ticket['ticket_id']}")
            builder.button(text="🗑️ Удалить", callback_data=f"delete_ticket:{ticket['ticket_id']}")

            def format_dt(dt_str):
                if not dt_str: return "н/д"
                try:
                    dt_str = dt_str.replace('Z', '+00:00')
                    if '.' in dt_str.split('+')[0]:
                        dt_obj = datetime.fromisoformat(dt_str)
                    else:
                        parts = dt_str.split('+')
                        dt_part = parts[0]
                        tz_part = parts[1] if len(parts) > 1 else None
                        dt_part += ".000000"
                        full_dt_str = dt_part + ('+' + tz_part if tz_part else '')
                        dt_obj = datetime.fromisoformat(full_dt_str)
                    return dt_obj.strftime('%d.%m.%Y в %H:%M')
                except (ValueError, TypeError) as e:
                    logger.warning(f"Could not parse date string '{dt_str}': {e}")
                    return "н/д"

            def esc(v):
                return html.escape(str(v)) if v else "н/д"

            number = ticket.get('train_number')
            is_flight = not ticket.get('wagon_number') and bool(re.fullmatch(r"[A-Z0-9]{2} ?\d{2,4}", number or ""))
            if is_flight:
                trip = f"Рейс: <b>{esc(number)}</b>"
                if ticket.get('seat_number'):
                    trip += f" | Место: <b>{esc(ticket.get('seat_number'))}</b>"
            else:
                trip = (f"Поезд: <b>{esc(number)}</b> | Вагон: <b>{esc(ticket.get('wagon_number'))}</b> | "
                        f"Место: <b>{esc(ticket.get('seat_number'))}</b>")
            text = (
                f"<b>{esc(ticket.get('title'))}</b>\n\n"
                f"Пассажир: <b>{esc(ticket.get('passenger_name'))}</b>\n"
                f"{trip}\n\n"
                f"📍 <b>Отправление:</b> {esc(ticket.get('departure_station'))}\n"
                f"   {format_dt(ticket.get('departure_datetime'))}\n"
                f"🏁 <b>Прибытие:</b> {esc(ticket.get('arrival_station'))}\n"
                f"   {format_dt(ticket.get('arrival_datetime'))}"
            )
            try:
                await self.bot.send_message(chat_id, text, reply_markup=builder.as_markup(), parse_mode="HTML")
            except Exception as e:
                logger.error(f"Failed to send ticket info: {e}")

    async def _handle_wishlist_view(self, value: dict):
        telegram_id = value.get("telegram_id")
        owner_user_id = value.get("owner_user_id")
        items = value.get("items", [])
        logger.info(f"Got wishlist for {telegram_id}, owner {owner_user_id}")
        if not telegram_id or owner_user_id is None:
            logger.warning(f"Invalid wishlist payload: {value}")
            return
        ctx = FSMContext(self.storage, key=StorageKey(bot_id=self.bot.id, user_id=telegram_id, chat_id=telegram_id))
        if not items:
            text = ("Твой вишлист пока пуст." if str(owner_user_id) == str(telegram_id)
                    else "Этот саботажник ничего не добавил.")
            await self._send_with_main_menu(telegram_id, text)
            return
        await ctx.set_state(WishlistBrowser.browsing)
        await ctx.set_data({
            "items": items, "current_index": 0, "owner_user_id": owner_user_id
        })
        try:
            text, markup = await build_wishlist_page(ctx, telegram_id)
        except Exception as build_e:
            logger.error(f"Error building wishlist page: {build_e}", exc_info=True)
            await self.bot.send_message(telegram_id, "Ошибка при подготовке вишлиста для отображения.")
            return
        try:
            kb = ReplyKeyboardMarkup(keyboard=[[KeyboardButton(text=CLOSE_WISHLIST_BUTTON)]], resize_keyboard=True)
            if markup:
                await self.bot.send_message(telegram_id, text, reply_markup=markup, parse_mode=None,
                                            disable_web_page_preview=False)
                await self.bot.send_message(telegram_id, "Используйте кнопки выше для навигации.", reply_markup=kb)
            else:
                await self.bot.send_message(telegram_id, text, parse_mode=None, disable_web_page_preview=False)
                await self.bot.send_message(telegram_id, "Вишлист пуст или ошибка.", reply_markup=kb)
        except Exception as e:
            logger.error(f"Failed to send wishlist view message (plain text): {e}. Text: {text}")
            await self.bot.send_message(telegram_id, "Произошла ошибка при отображении вишлиста.")

    async def _handle_user_list_response(self, value: dict):
        admin_id = value.get("admin_id")
        users = value.get("users", [])
        if not admin_id:
            logger.warning(f"No admin_id in user list: {value}")
            return
        ctx = FSMContext(self.storage, key=StorageKey(bot_id=self.bot.id, user_id=admin_id, chat_id=admin_id))
        if not users:
            await self.bot.send_message(admin_id, "Нет юзеров для удаления.")
            return
        builder = InlineKeyboardBuilder()
        for user in users:
            user_id = user.get("id")
            username = user.get("username")
            label = f"@{username}" if username else f"ID: {user_id}"
            builder.row(InlineKeyboardButton(text=f"🗑️ {label}", callback_data=f"remove_user_confirm:{user_id}"))
        builder.row(InlineKeyboardButton(text="❌ Отмена", callback_data="remove_user_cancel"))
        await self.bot.send_message(admin_id, "Выбери юзера для удаления:", reply_markup=builder.as_markup())
        await ctx.set_state(UserRemoval.choosing_user)

    async def _handle_booked_items_view(self, value: dict):
        telegram_id = value.get("telegram_id")
        booked_items = value.get("booked_items", [])
        logger.info(f"Received {len(booked_items)} booked items for user {telegram_id}")
        if not telegram_id:
            logger.warning(f"No telegram_id in booked_items_view payload: {value}")
            return

        ctx = FSMContext(self.storage, key=StorageKey(bot_id=self.bot.id, user_id=telegram_id, chat_id=telegram_id))

        if not booked_items:
            await self._send_with_main_menu(telegram_id, "Ты пока ничего не забронировал.")
            return

        await ctx.set_state(BookedItemsBrowser.browsing)
        await ctx.set_data({
            "booked_items": booked_items,
            "current_index": 0,
            "viewer_user_id": telegram_id
        })

        try:
            text, markup = await build_booked_item_page(ctx, telegram_id)
        except Exception as build_e:
            logger.error(f"Error building booked item page: {build_e}", exc_info=True)
            await self.bot.send_message(telegram_id, "Ошибка при подготовке списка броней.")
            return

        try:
            kb = ReplyKeyboardMarkup(keyboard=[[KeyboardButton(text=CLOSE_BOOKED_BUTTON)]], resize_keyboard=True)
            if markup:
                await self.bot.send_message(telegram_id, text, reply_markup=markup, parse_mode=None,
                                            disable_web_page_preview=False)
                await self.bot.send_message(telegram_id, "Используйте кнопки выше для навигации.", reply_markup=kb)
            else:
                await self.bot.send_message(telegram_id, text, parse_mode=None, disable_web_page_preview=False)
                await self.bot.send_message(telegram_id, "Список броней пуст или ошибка.", reply_markup=kb)
        except Exception as e:
            logger.error(f"Failed to send booked items list: {e}. Text: {text}")
            await self.bot.send_message(telegram_id, "Ошибка при отображении списка забронированных товаров.")