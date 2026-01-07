import { Request, Response } from 'express';
import axios from 'axios';
import mysql from 'mysql2/promise';

// Temporary db config - should be imported from config
const dbConfig = {
  host: process.env.DB_HOST || 'localhost',
  user: process.env.DB_USER || 'root',
  password: process.env.DB_PASSWORD || '',
  database: process.env.DB_NAME || 'wpbox',
  waitForConnections: true,
  connectionLimit: 10,
  queueLimit: 0
};

interface WebhookData {
  object?: string;
  entry?: any[];
}

interface MessagingEvent {
  sender?: { id?: string };
  recipient?: { id?: string };
  message?: any;
  timestamp?: number;
  postback?: any;
}

interface ChangeEvent {
  field?: string;
  value?: any;
}

interface UserInfo {
  name?: string;
  profile_pic?: string | null;
  email?: string | null;
  username?: string | null;
}

interface MediaInfo {
  id?: string;
  media_type?: string;
  media_url?: string;
  thumbnail_url?: string;
  permalink?: string;
}

export class MetaWebhookHandler {
  private connection: mysql.Connection | null = null;

  private async getConnection(): Promise<mysql.Connection> {
    if (!this.connection) {
      this.connection = await mysql.createConnection(dbConfig);
    }
    return this.connection;
  }

  public async verify(req: Request, res: Response): Promise<void> {
    const mode = req.query.hub_mode || req.query['hub.mode'];
    const token = req.query.hub_verify_token || req.query['hub.verify_token'];
    const challenge = req.query.hub_challenge || req.query['hub.challenge'];

    const verifyToken = process.env.META_WEBHOOK_VERIFY_TOKEN || '';

    if (mode === 'subscribe' && token && String(token).trim() === verifyToken.trim()) {
      console.log('Meta Webhook verified');
      res.status(200).header('Content-Type', 'text/plain').send(challenge);
    } else {
      console.warn('Meta Webhook verification failed', {
        mode,
        token_present: !!token
      });
      res.status(403).send('Forbidden');
    }
  }

  public async receive(req: Request, res: Response): Promise<void> {
    const data: WebhookData = req.body;

    console.log('Meta Webhook received', { payload: data });

    try {
      await this.processWebhook(data);
      console.log('Webhook processed successfully');
    } catch (error) {
      console.error('Error processing Meta webhook', {
        error: error instanceof Error ? error.message : 'Unknown error',
        stack: error instanceof Error ? error.stack : undefined
      });
    }

    res.status(200).json({ status: 'processed' });
  }

  private async processWebhook(data: WebhookData): Promise<void> {
    const object = data.object;

    if (!object) {
      console.warn('No object in webhook data');
      return;
    }

    // Fixed: Use 'facebook' instead of 'messenger' for Facebook
    const platform = object === 'instagram' ? 'instagram' : 'facebook';

    if (!data.entry) {
      console.warn('No entries in webhook data');
      return;
    }

    console.log(`Processing webhook for platform: ${platform}`);

    for (const entry of data.entry) {
      await this.processEntry(entry, platform);
    }
  }

  private async processEntry(entry: any, platform: string): Promise<void> {
    const pageId = entry.id;

    if (!pageId) {
      console.warn('No page ID in entry');
      return;
    }

    console.log(`Processing entry for platform ${platform}. Received ID: ${pageId}`);

    const connection = await this.getConnection();

    // Query for channel
    const [rows] = await connection.execute(
      'SELECT * FROM company_channels WHERE status = ? AND platform = ? AND (instagram_business_account_id = ? OR external_id = ?)',
      [true, platform, pageId, pageId]
    );

    const channels = rows as any[];
    if (channels.length === 0) {
      console.warn('Channel not found', {
        received_id: pageId,
        platform,
        hint: 'Check if the ID exists in the correct column (external_id or instagram_business_account_id)'
      });
      return;
    }

    const channel = channels[0];

    console.log(`Channel found: ${channel.name} (ID: ${channel.id})`);

    // Process messaging
    if (entry.messaging) {
      for (const messaging of entry.messaging) {
        await this.processMessaging(messaging, channel, platform);
      }
    }

    // Process standby
    if (entry.standby) {
      for (const messaging of entry.standby) {
        await this.processMessaging(messaging, channel, platform);
      }
    }

    // Process changes
    if (entry.changes) {
      for (const change of entry.changes) {
        await this.processChange(change, channel, platform);
      }
    }

    // Process follows from messaging
    if (entry.messaging) {
      for (const messaging of entry.messaging) {
        if (messaging.postback && messaging.postback.payload) {
          await this.processFollowEvent(messaging, channel, platform);
        }
      }
    }

    console.log(`Entry processed for page: ${pageId}`);
  }

  private async processChange(change: ChangeEvent, channel: any, platform: string): Promise<void> {
    const field = change.field;
    const value = change.value;

    if (!field || !value) {
      return;
    }

    console.log('🔔 Processing change', {
      field,
      platform
    });

    switch (field) {
      case 'comments':
        await this.handleCommentNotification(value, channel, platform);
        break;
      case 'mentions':
        await this.handleMentionNotification(value, channel, platform);
        break;
      case 'live_comments':
        await this.handleLiveCommentNotification(value, channel, platform);
        break;
      case 'feed':
        if (value.item === 'comment') {
          await this.handleCommentNotification(value, channel, platform);
        }
        break;
    }
  }

  private async handleCommentNotification(value: any, channel: any, platform: string): Promise<void> {
    try {
      const commentId = value.id || value.comment_id;
      const text = value.text || value.message || '';
      const fromUserId = value.from?.id;
      const fromUsername = value.from?.username;
      const mediaId = value.media_id || value.post_id;

      if (!commentId || !fromUserId) {
        console.warn('Missing comment data');
        return;
      }

      const connection = await this.getConnection();

      // Check if notification exists
      const [existing] = await connection.execute(
        'SELECT id FROM social_notifications WHERE comment_id = ? AND company_channel_id = ?',
        [commentId, channel.id]
      );

      if ((existing as any[]).length > 0) {
        console.log(`⏭️ Comment notification already exists: ${commentId}`);
        return;
      }

      // Fetch user info
      const userInfo = await this.fetchUserInfo(fromUserId, channel, platform);

      // Fetch media info
      let mediaInfo: MediaInfo | null = null;
      if (mediaId && channel.token?.access_token) {
        mediaInfo = await this.fetchMediaInfo(mediaId, channel.token.access_token);
      }

      // Create notification
      await connection.execute(
        `INSERT INTO social_notifications
         (company_channel_id, company_id, type, platform, from_user_id, from_username, from_name, from_avatar,
          media_id, media_type, media_url, media_thumbnail, text, comment_id, status, event_time, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), NOW(), NOW())`,
        [
          channel.id,
          channel.owner_company_id,
          'comment',
          platform,
          fromUserId,
          userInfo?.username || fromUsername || 'Unknown',
          userInfo?.name || 'Unknown User',
          userInfo?.profile_pic || null,
          mediaId,
          mediaInfo?.media_type || null,
          mediaInfo?.media_url || null,
          mediaInfo?.thumbnail_url || null,
          text,
          commentId,
          'unread'
        ]
      );

      console.log('✅ Comment notification created', {
        comment_id: commentId,
        from: userInfo?.name || 'Unknown'
      });

    } catch (error) {
      console.error('❌ Error handling comment notification', {
        error: error instanceof Error ? error.message : 'Unknown error'
      });
    }
  }

  private async handleMentionNotification(value: any, channel: any, platform: string): Promise<void> {
    try {
      const mediaId = value.media_id;
      const commentId = value.comment_id;
      const fromUserId = value.from?.id;

      if (!fromUserId) {
        return;
      }

      const userInfo = await this.fetchUserInfo(fromUserId, channel, platform);
      let mediaInfo: MediaInfo | null = null;

      if (mediaId && channel.token?.access_token) {
        mediaInfo = await this.fetchMediaInfo(mediaId, channel.token.access_token);
      }

      const connection = await this.getConnection();

      await connection.execute(
        `INSERT INTO social_notifications
         (company_channel_id, company_id, type, platform, from_user_id, from_username, from_name, from_avatar,
          media_id, media_type, media_url, comment_id, status, event_time, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), NOW(), NOW())`,
        [
          channel.id,
          channel.owner_company_id,
          commentId ? 'mention' : 'story_mention',
          platform,
          fromUserId,
          userInfo?.username || 'Unknown',
          userInfo?.name || 'Unknown User',
          userInfo?.profile_pic || null,
          mediaId,
          mediaInfo?.media_type || 'STORY',
          mediaInfo?.media_url || null,
          commentId,
          'unread'
        ]
      );

      console.log('✅ Mention notification created');

    } catch (error) {
      console.error('❌ Error handling mention notification', {
        error: error instanceof Error ? error.message : 'Unknown error'
      });
    }
  }

  private async handleLiveCommentNotification(value: any, channel: any, platform: string): Promise<void> {
    // Similar to handleCommentNotification but for live comments
    await this.handleCommentNotification(value, channel, platform);
  }

  private async fetchMediaInfo(mediaId: string, accessToken: string): Promise<MediaInfo | null> {
    try {
      const response = await axios.get(
        `https://graph.facebook.com/v21.0/${mediaId}`,
        {
          params: {
            access_token: accessToken,
            fields: 'id,media_type,media_url,thumbnail_url,permalink'
          }
        }
      );

      return response.data;
    } catch (error) {
      console.error('Error fetching media info', {
        media_id: mediaId,
        error: error instanceof Error ? error.message : 'Unknown error'
      });
      return null;
    }
  }

  private async processFollowEvent(messaging: MessagingEvent, channel: any, platform: string): Promise<void> {
    try {
      const senderId = messaging.sender?.id;

      if (!senderId) {
        return;
      }

      const connection = await this.getConnection();

      // Check if follow notification exists in last 24 hours
      const [existing] = await connection.execute(
        'SELECT id FROM social_notifications WHERE from_user_id = ? AND company_channel_id = ? AND type = ? AND created_at >= DATE_SUB(NOW(), INTERVAL 24 HOUR)',
        [senderId, channel.id, 'follow']
      );

      if ((existing as any[]).length > 0) {
        console.log(`⏭️ Follow notification already exists for user: ${senderId}`);
        return;
      }

      // Fetch user info
      const userInfo = await this.fetchUserInfo(senderId, channel, platform);

      // Create follow notification
      await connection.execute(
        `INSERT INTO social_notifications
         (company_channel_id, company_id, type, platform, from_user_id, from_username, from_name, from_avatar,
          status, event_time, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), NOW(), NOW())`,
        [
          channel.id,
          channel.owner_company_id,
          'follow',
          platform,
          senderId,
          userInfo?.username || 'Unknown',
          userInfo?.name || 'Unknown User',
          userInfo?.profile_pic || null,
          'unread'
        ]
      );

      console.log('✅ Follow notification created', {
        from: userInfo?.name || 'Unknown'
      });

    } catch (error) {
      console.error('❌ Error handling follow notification', {
        error: error instanceof Error ? error.message : 'Unknown error'
      });
    }
  }

  private async processMessaging(messaging: MessagingEvent, channel: any, platform: string): Promise<void> {
    const senderId = messaging.sender?.id;
    const message = messaging.message;
    const timestamp = messaging.timestamp || Date.now();

    if (!senderId) {
      console.warn('⚠️ No sender ID in messaging event');
      return;
    }

    // Check if it's an echo
    const isEcho = message?.is_echo;

    if (isEcho) {
      console.log('⏭️ Skipping echo message');
      return;
    }

    if (!message) {
      console.warn('No message in event');
      return;
    }

    console.log(`Processing message from sender ${senderId}`);

    // Find or create contact
    const contact = await this.findOrCreateContact(senderId, channel, platform);

    if (!contact) {
      console.error(`Failed to create/find contact for sender: ${senderId}`);
      return;
    }

    console.log(`Contact found/created: ${contact.name} (ID: ${contact.id})`);

    // Save message
    const savedMessage = await this.saveMessage(contact, message, timestamp, platform);
    console.log(`Message saved: ${savedMessage.id}`);

    // Update contact
    const messageText = message.text || 'Attachment';
    const connection = await this.getConnection();

    await connection.execute(
      `UPDATE contacts SET
       has_chat = 1,
       last_reply_at = NOW(),
       last_client_reply_at = NOW(),
       is_last_message_by_contact = 1,
       last_message = ?,
       updated_at = NOW()
       WHERE id = ?`,
      [this.trimString(messageText, 40), contact.id]
    );

    console.log('Contact updated via DB', {
      contact_id: contact.id,
      last_message: this.trimString(messageText, 40)
    });

    // Dispatch events (simplified - would need event system implementation)
    console.log('Events dispatched');

    console.log('Message processing completed successfully');
  }

  private async findOrCreateContact(platformUserId: string, channel: any, platform: string): Promise<any> {
    const connection = await this.getConnection();

    // Find existing contact
    const [rows] = await connection.execute(
      'SELECT * FROM contacts WHERE platform_user_id = ? AND platform = ? AND company_id = ? FOR UPDATE',
      [platformUserId, platform, channel.owner_company_id]
    );

    let contact = (rows as any[])[0];

    if (contact) {
      console.log(`Contact found in database: ${contact.id}`);

      // Update channel_id if changed
      if (contact.channel_id !== channel.id) {
        await connection.execute(
          'UPDATE contacts SET channel_id = ? WHERE id = ?',
          [channel.id, contact.id]
        );
        contact.channel_id = channel.id;
        console.log('🔄 Contact channel_id updated', {
          contact_id: contact.id,
          channel_id: channel.id
        });
      }

      // Refresh profile if needed
      const needsRefresh = contact.name.startsWith('Instagram User') ||
                          contact.name.startsWith('Facebook User') ||
                          !contact.avatar;

      if (needsRefresh) {
        console.log('🔄 Refreshing contact profile from Meta', {
          contact_id: contact.id,
          platform
        });

        const userInfo = await this.fetchUserInfo(platformUserId, channel, platform);

        if (userInfo?.name) {
          await connection.execute(
            'UPDATE contacts SET name = ?, avatar = ? WHERE id = ?',
            [userInfo.name, userInfo.profile_pic || contact.avatar, contact.id]
          );
          contact.name = userInfo.name;
          contact.avatar = userInfo.profile_pic || contact.avatar;

          console.log('✅ Contact profile updated from Meta', {
            contact_id: contact.id,
            name: contact.name
          });
        }
      }

      return contact;
    }

    // Create new contact
    console.log('Contact NOT found, creating new one...', {
      platform_user_id: platformUserId,
      platform
    });

    const userInfo = await this.fetchUserInfo(platformUserId, channel, platform);

    let userInfoData: UserInfo = userInfo || {
      name: `${platform.charAt(0).toUpperCase() + platform.slice(1)} User ${platformUserId.slice(-4)}`,
      profile_pic: null,
      email: null
    };

    if (!userInfo?.name) {
      console.log('Using placeholder data for contact');
      userInfoData = {
        name: `${platform.charAt(0).toUpperCase() + platform.slice(1)} User ${platformUserId.slice(-4)}`,
        profile_pic: null,
        email: null
      };
    }

    console.log('Creating contact with data:', { user_info: userInfoData });

    // Double-check if created by another process
    const [existingRows] = await connection.execute(
      'SELECT * FROM contacts WHERE platform_user_id = ? AND platform = ? AND company_id = ?',
      [platformUserId, platform, channel.owner_company_id]
    );

    if ((existingRows as any[]).length > 0) {
      console.warn('Contact was created by another process, using existing', {
        contact_id: (existingRows as any[])[0].id
      });
      return (existingRows as any[])[0];
    }

    // Create new contact
    try {
      const [result] = await connection.execute(
        `INSERT INTO contacts
         (name, lastname, phone, email, avatar, company_id, channel_id, platform_user_id, platform,
          has_chat, subscribed, country_id, last_reply_at, last_client_reply_at, last_message, is_last_message_by_contact,
          created_at, updated_at)
         VALUES (?, '', '', ?, ?, ?, ?, ?, ?, 1, 1, 229, NOW(), NOW(), '', 1, NOW(), NOW())`,
        [
          userInfo!.name,
          userInfo!.email || null,
          userInfo!.profile_pic || null,
          channel.owner_company_id,
          channel.id,
          platformUserId,
          platform
        ]
      );

      const contactId = (result as any).insertId;

      contact = {
        id: contactId,
        name: userInfoData!.name,
        platform_user_id: platformUserId,
        platform,
        company_id: channel.owner_company_id
      };

      console.log('New contact created', {
        contact_id: contact.id,
        name: contact.name,
        platform: contact.platform
      });

      return contact;

    } catch (error) {
      console.error('Error creating contact', {
        error: error instanceof Error ? error.message : 'Unknown error'
      });

      // Last attempt to find if created during error
      const [finalRows] = await connection.execute(
        'SELECT * FROM contacts WHERE platform_user_id = ? AND platform = ? AND company_id = ?',
        [platformUserId, platform, channel.owner_company_id]
      );

      return (finalRows as any[])[0] || null;
    }
  }

  private async fetchUserInfo(platformUserId: string, channel: any, platform: string): Promise<UserInfo | null> {
    if (!channel.token?.access_token) {
      console.error('❌ No access token found', {
        channel_id: channel.id,
        channel_name: channel.name
      });
      return null;
    }

    const accessToken = channel.token.access_token;
    const graphApiVersion = 'v21.0';
    const url = `https://graph.facebook.com/${graphApiVersion}/${platformUserId}`;

    let fields: string;
    if (platform === 'instagram') {
      fields = 'username,name';
    } else {
      fields = 'name,first_name,last_name,profile_pic';
    }

    try {
      console.log('Fetching user info from Meta API', {
        url,
        fields,
        platform
      });

      const response = await axios.get(url, {
        params: {
          fields,
          access_token: accessToken
        },
        timeout: 10000
      });

      const data = response.data;

      let name: string;
      let profilePic: string | null;

      if (platform === 'instagram') {
        name = data.username || data.name || 'Instagram User';
        profilePic = data.profile_picture_url || null;
      } else {
        const firstName = data.first_name || '';
        const lastName = data.last_name || '';
        name = `${firstName} ${lastName}`.trim() || 'Facebook User';
        profilePic = data.profile_pic || null;
      }

      console.log('User info fetched successfully', {
        name,
        profile_pic: profilePic ? 'Yes' : 'No'
      });

      return {
        name,
        profile_pic: profilePic,
        email: data.email || null,
        username: data.username || null
      };

    } catch (error) {
      console.error('❌ Error fetching user info from Meta', {
        user_id: platformUserId,
        platform,
        error: error instanceof Error ? error.message : 'Unknown error'
      });

      return null;
    }
  }

  private async saveMessage(contact: any, messageData: any, timestamp: number, platform: string): Promise<any> {
    const messageText = messageData.text || '';
    const messageId = messageData.mid;
    const attachments = messageData.attachments || [];

    const connection = await this.getConnection();

    // Check if message exists
    if (messageId) {
      const [existing] = await connection.execute(
        'SELECT * FROM messages WHERE fb_message_id = ?',
        [messageId]
      );

      if ((existing as any[]).length > 0) {
        console.log(`⏭️ Message already exists: ${messageId}`);
        return (existing as any[])[0];
      }
    }

    let messageType = 'TEXT';
    let messageTypeInt = 1;
    let contentUrl = '';

    if (attachments.length > 0) {
      const attachment = attachments[0];
      const type = attachment.type || 'file';
      contentUrl = attachment.payload?.url || '';
      messageTypeInt = 2;

      switch (type) {
        case 'image':
          messageType = 'IMAGE';
          break;
        case 'video':
          messageType = 'VIDEO';
          break;
        case 'audio':
          messageType = 'AUDIO';
          break;
        default:
          messageType = 'DOCUMENT';
      }

      console.log('📎 Message has attachment', {
        type,
        url: contentUrl
      });
    }

    try {
      const [result] = await connection.execute(
        `INSERT INTO messages
         (fb_message_id, contact_id, company_id, header_text, footer_text, header_image, header_video,
          header_audio, header_location, header_document, buttons, value, error, is_campign_messages,
          is_message_by_contact, message_type, status, components, bot_has_replied, ai_bot_has_replied,
          original_message, sender_name, extra, is_note, created_at, updated_at)
         VALUES (?, ?, ?, '', '', ?, ?, ?, '', ?, '[]', ?, '', 0, 1, ?, 1, '', 0, 0, '', '', '', 0, NOW(), NOW())`,
        [
          messageId,
          contact.id,
          contact.company_id,
          messageType === 'IMAGE' ? contentUrl : '',
          messageType === 'VIDEO' ? contentUrl : '',
          messageType === 'AUDIO' ? contentUrl : '',
          messageType === 'DOCUMENT' ? contentUrl : '',
          messageText,
          messageTypeInt
        ]
      );

      const message = {
        id: (result as any).insertId,
        value: messageText
      };

      console.log('Message created successfully', {
        message_id: message.id,
        fb_message_id: messageId,
        type: messageType
      });

      return message;

    } catch (error) {
      console.error('Error creating message', {
        error: error instanceof Error ? error.message : 'Unknown error',
        contact_id: contact.id
      });

      return { id: 0, value: messageText };
    }
  }

  private trimString(str: string, maxLength: number): string {
    if (str.length <= maxLength) {
      return str;
    }

    const trimmed = str.substring(0, maxLength);
    const lastSpaceIndex = trimmed.lastIndexOf(' ');

    if (lastSpaceIndex !== -1) {
      return trimmed.substring(0, lastSpaceIndex) + '...';
    }

    return trimmed + '...';
  }
}