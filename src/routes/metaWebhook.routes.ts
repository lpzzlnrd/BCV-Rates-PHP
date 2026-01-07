import { Router } from 'express';
import { MetaWebhookHandler } from '../controllers/metaWebhook.controller';

const router = Router();
const webhookHandler = new MetaWebhookHandler();

// Webhook verification endpoint
router.get('/webhook', (req, res) => webhookHandler.verify(req, res));

// Webhook receive endpoint
router.post('/webhook', (req, res) => webhookHandler.receive(req, res));

export default router;