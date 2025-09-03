from torch import nn
from transformers import BertTokenizer, BertModel, BertConfig, PreTrainedModel

class SentimentClassifierConfig(BertConfig):
	def __init__(self, n_classes=2, **kwargs):
		super().__init__(**kwargs)
		self.n_classes = n_classes


class SentimentClassifier(PreTrainedModel):
	config_class = SentimentClassifierConfig
	def __init__(self, config):
		super().__init__(config)
		self.bert = BertModel(config)
		self.drop = nn.Dropout(p=0.3)
		self.out = nn.Linear(config.hidden_size, config.n_classes)
		self.softmax = nn.Softmax(dim=1)  # Softmax layer to convert logits to probabilities

		# simpan weight default
		self.post_init()
  
	def forward(self, input_ids, attention_mask):
		outputs = self.bert(input_ids=input_ids, attention_mask=attention_mask)
		pooled_output = outputs.pooler_output
		output = self.drop(pooled_output)
		output = self.out(output)
		return self.softmax(output) 

	# def forward(self, input_ids, attention_mask=None, labels=None):
	# 	outputs = self.bert(input_ids=input_ids, attention_mask=attention_mask)
	# 	pooled_output = outputs.pooler_output
	# 	x = self.drop(pooled_output)
	# 	logits = self.out(x)
	# 	probs = nn.functional.softmax(logits, dim=1)
	# 	loss = None
  
	# 	if labels is not None:
	# 		loss = nn.functional.cross_entropy(logits, labels)
		
	# 	return {"loss": loss, "logits": logits, "probs": probs}

	@classmethod
	def load_tokenizer(cls, pre_trained_model_name):
		"""
		Load the tokenizer for the model.
		"""
		try:
			tokenizer = BertTokenizer.from_pretrained(pre_trained_model_name)
			# print(f"[INFO] Tokenizer loaded successfully from {pre_trained_model_name}")
			return tokenizer
		except Exception as e:
			# print(f"[ERROR] Failed to load tokenizer: {e}")
			return None

	
