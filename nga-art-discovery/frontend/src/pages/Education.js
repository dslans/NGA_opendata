import React, { useState, useEffect, useRef } from 'react';
import { useNavigate, useLocation } from 'react-router-dom';
import styled from 'styled-components';
import axios from 'axios';
import { motion, AnimatePresence } from 'framer-motion';
import { 
  GraduationCap,
  MessageCircle,
  BookOpen,
  Brain,
  Trophy,
  ChevronRight,
  Send,
  Sparkles,
  Eye,
  Palette,
  Clock,
  Target,
  User,
  Bot,
  Lightbulb,
  HelpCircle,
  Award,
  TrendingUp
} from 'lucide-react';

const Container = styled.div`
  min-height: 100vh;
  background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
  padding-top: ${props => props.theme.spacing.xl};
`;

const Header = styled.div`
  text-align: center;
  color: white;
  padding: ${props => props.theme.spacing['2xl']} ${props => props.theme.spacing.lg};
  max-width: 800px;
  margin: 0 auto;
`;

const Title = styled.h1`
  font-size: 3rem;
  font-weight: 700;
  margin-bottom: ${props => props.theme.spacing.md};
`;

const Subtitle = styled.p`
  font-size: 1.3rem;
  opacity: 0.95;
  margin-bottom: ${props => props.theme.spacing.xl};
`;

const MainContent = styled.div`
  max-width: 1400px;
  margin: 0 auto;
  padding: 0 ${props => props.theme.spacing.lg};
  display: grid;
  grid-template-columns: 1fr 2fr 1fr;
  gap: ${props => props.theme.spacing.xl};
  
  @media (max-width: 1024px) {
    grid-template-columns: 1fr;
  }
`;

const LeftPanel = styled.div`
  @media (max-width: 1024px) {
    order: 2;
  }
`;

const CenterPanel = styled.div`
  @media (max-width: 1024px) {
    order: 1;
  }
`;

const RightPanel = styled.div`
  @media (max-width: 1024px) {
    order: 3;
  }
`;

const Card = styled(motion.div)`
  background: white;
  border-radius: ${props => props.theme.borderRadius.xl};
  box-shadow: ${props => props.theme.shadows.lg};
  padding: ${props => props.theme.spacing.xl};
  margin-bottom: ${props => props.theme.spacing.xl};
`;

const CardHeader = styled.div`
  display: flex;
  align-items: center;
  gap: ${props => props.theme.spacing.md};
  margin-bottom: ${props => props.theme.spacing.lg};
`;

const CardTitle = styled.h2`
  font-size: 1.3rem;
  font-weight: 600;
  color: ${props => props.theme.colors.text};
`;

const IconWrapper = styled.div`
  width: 40px;
  height: 40px;
  border-radius: ${props => props.theme.borderRadius.lg};
  background: ${props => props.gradient || 'linear-gradient(135deg, #667eea 0%, #764ba2 100%)'};
  display: flex;
  align-items: center;
  justify-content: center;
  color: white;
`;

const LearningModules = styled.div`
  display: flex;
  flex-direction: column;
  gap: ${props => props.theme.spacing.md};
`;

const ModuleCard = styled(motion.div)`
  background: ${props => props.active ? 
    'linear-gradient(135deg, #667eea 0%, #764ba2 100%)' : 
    props.theme.colors.gray50};
  padding: ${props => props.theme.spacing.md};
  border-radius: ${props => props.theme.borderRadius.lg};
  cursor: pointer;
  transition: all 0.3s ease;
  color: ${props => props.active ? 'white' : props.theme.colors.text};
  
  &:hover {
    transform: translateX(4px);
    box-shadow: ${props => props.theme.shadows.md};
  }
`;

const ModuleTitle = styled.h3`
  font-size: 1rem;
  font-weight: 600;
  margin-bottom: ${props => props.theme.spacing.xs};
`;

const ModuleDescription = styled.p`
  font-size: 0.9rem;
  opacity: 0.9;
`;

const ChatContainer = styled.div`
  height: 500px;
  display: flex;
  flex-direction: column;
`;

const ChatMessages = styled.div`
  flex: 1;
  overflow-y: auto;
  padding: ${props => props.theme.spacing.lg};
  background: ${props => props.theme.colors.gray50};
  border-radius: ${props => props.theme.borderRadius.lg};
  margin-bottom: ${props => props.theme.spacing.md};
`;

const Message = styled(motion.div)`
  display: flex;
  gap: ${props => props.theme.spacing.md};
  margin-bottom: ${props => props.theme.spacing.lg};
  align-items: flex-start;
  flex-direction: ${props => props.isUser ? 'row-reverse' : 'row'};
`;

const MessageAvatar = styled.div`
  width: 36px;
  height: 36px;
  border-radius: 50%;
  background: ${props => props.isUser ? 
    props.theme.colors.primary : 
    'linear-gradient(135deg, #667eea 0%, #764ba2 100%)'};
  display: flex;
  align-items: center;
  justify-content: center;
  color: white;
  flex-shrink: 0;
`;

const MessageContent = styled.div`
  max-width: 70%;
  background: ${props => props.isUser ? props.theme.colors.primary : 'white'};
  color: ${props => props.isUser ? 'white' : props.theme.colors.text};
  padding: ${props => props.theme.spacing.md};
  border-radius: ${props => props.theme.borderRadius.lg};
  box-shadow: ${props => props.theme.shadows.sm};
`;

const MessageText = styled.p`
  font-size: 1rem;
  line-height: 1.5;
`;

const ChatInput = styled.form`
  display: flex;
  gap: ${props => props.theme.spacing.md};
`;

const Input = styled.input`
  flex: 1;
  padding: ${props => props.theme.spacing.md};
  border: 2px solid ${props => props.theme.colors.gray300};
  border-radius: ${props => props.theme.borderRadius.lg};
  font-size: 1rem;
  
  &:focus {
    outline: none;
    border-color: ${props => props.theme.colors.primary};
  }
`;

const SendButton = styled.button`
  background: ${props => props.theme.colors.primary};
  color: white;
  border: none;
  padding: ${props => props.theme.spacing.md};
  border-radius: ${props => props.theme.borderRadius.lg};
  cursor: pointer;
  display: flex;
  align-items: center;
  gap: ${props => props.theme.spacing.sm};
  transition: all 0.3s ease;
  
  &:hover {
    background: ${props => props.theme.colors.primaryDark};
  }
  
  &:disabled {
    opacity: 0.5;
    cursor: not-allowed;
  }
`;

const QuickActions = styled.div`
  display: flex;
  flex-wrap: wrap;
  gap: ${props => props.theme.spacing.sm};
  margin-top: ${props => props.theme.spacing.md};
`;

const QuickActionButton = styled.button`
  background: white;
  color: ${props => props.theme.colors.primary};
  border: 2px solid ${props => props.theme.colors.primary};
  padding: ${props => props.theme.spacing.xs} ${props => props.theme.spacing.md};
  border-radius: ${props => props.theme.borderRadius.full};
  font-size: 0.9rem;
  cursor: pointer;
  transition: all 0.3s ease;
  
  &:hover {
    background: ${props => props.theme.colors.primary};
    color: white;
  }
`;

const ProgressSection = styled.div``;

const ProgressItem = styled.div`
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding: ${props => props.theme.spacing.md} 0;
  border-bottom: 1px solid ${props => props.theme.colors.gray200};
  
  &:last-child {
    border-bottom: none;
  }
`;

const ProgressLabel = styled.div`
  display: flex;
  align-items: center;
  gap: ${props => props.theme.spacing.sm};
  font-size: 0.95rem;
  color: ${props => props.theme.colors.textLight};
`;

const ProgressValue = styled.div`
  font-weight: 600;
  color: ${props => props.theme.colors.text};
`;

const ProgressBar = styled.div`
  width: 100%;
  height: 8px;
  background: ${props => props.theme.colors.gray200};
  border-radius: ${props => props.theme.borderRadius.full};
  overflow: hidden;
  margin-top: ${props => props.theme.spacing.sm};
`;

const ProgressFill = styled.div`
  height: 100%;
  background: linear-gradient(90deg, #667eea 0%, #764ba2 100%);
  width: ${props => props.progress}%;
  transition: width 0.5s ease;
`;

const ArtworkPreview = styled.div`
  position: relative;
  margin-top: ${props => props.theme.spacing.lg};
`;

const ArtworkImage = styled.img`
  width: 100%;
  border-radius: ${props => props.theme.borderRadius.lg};
  cursor: pointer;
  transition: transform 0.3s ease;
  
  &:hover {
    transform: scale(1.02);
  }
`;

const ArtworkOverlay = styled.div`
  position: absolute;
  bottom: 0;
  left: 0;
  right: 0;
  background: linear-gradient(to top, rgba(0,0,0,0.8), transparent);
  color: white;
  padding: ${props => props.theme.spacing.lg};
  border-radius: 0 0 ${props => props.theme.borderRadius.lg} ${props => props.theme.borderRadius.lg};
`;

const ArtworkTitle = styled.h3`
  font-size: 1.1rem;
  margin-bottom: ${props => props.theme.spacing.xs};
`;

const ArtworkArtist = styled.p`
  font-size: 0.9rem;
  opacity: 0.9;
`;

const SuggestedQuestions = styled.div`
  display: flex;
  flex-direction: column;
  gap: ${props => props.theme.spacing.sm};
`;

const SuggestedQuestion = styled.button`
  background: ${props => props.theme.colors.gray50};
  border: 1px solid ${props => props.theme.colors.gray300};
  padding: ${props => props.theme.spacing.sm} ${props => props.theme.spacing.md};
  border-radius: ${props => props.theme.borderRadius.lg};
  text-align: left;
  cursor: pointer;
  transition: all 0.3s ease;
  font-size: 0.95rem;
  color: ${props => props.theme.colors.text};
  
  &:hover {
    background: ${props => props.theme.colors.primary};
    color: white;
    border-color: ${props => props.theme.colors.primary};
  }
`;

const LoadingDots = styled.div`
  display: flex;
  gap: 4px;
  
  span {
    width: 8px;
    height: 8px;
    background: ${props => props.theme.colors.primary};
    border-radius: 50%;
    animation: bounce 1.4s infinite ease-in-out both;
    
    &:nth-child(1) { animation-delay: -0.32s; }
    &:nth-child(2) { animation-delay: -0.16s; }
  }
  
  @keyframes bounce {
    0%, 80%, 100% { transform: scale(0); }
    40% { transform: scale(1); }
  }
`;

const API_BASE_URL = process.env.REACT_APP_API_BASE_URL || 'http://localhost:8000';

const Education = () => {
  const navigate = useNavigate();
  const location = useLocation();
  const messagesEndRef = useRef(null);
  
  const [messages, setMessages] = useState([
    {
      id: 1,
      isUser: false,
      text: "Welcome to your Art Education Journey! I'm your AI art tutor. What would you like to learn about today?",
      timestamp: new Date()
    }
  ]);
  const [inputValue, setInputValue] = useState('');
  const [isLoading, setIsLoading] = useState(false);
  const [currentModule, setCurrentModule] = useState('basics');
  const [sessionId, setSessionId] = useState(null);
  const [currentArtwork, setCurrentArtwork] = useState(null);
  const [userLevel, setUserLevel] = useState('beginner');
  const [progress, setProgress] = useState({
    lessonsCompleted: 0,
    questionsAsked: 0,
    artworksAnalyzed: 0,
    knowledgeScore: 0
  });

  const modules = [
    {
      id: 'basics',
      title: 'Art Fundamentals',
      description: 'Color, composition, and technique',
      icon: <Palette size={20} />
    },
    {
      id: 'history',
      title: 'Art History',
      description: 'Movements, periods, and context',
      icon: <Clock size={20} />
    },
    {
      id: 'analysis',
      title: 'Visual Analysis',
      description: 'How to read and interpret art',
      icon: <Eye size={20} />
    },
    {
      id: 'artists',
      title: 'Master Artists',
      description: 'Lives, techniques, and influences',
      icon: <User size={20} />
    },
    {
      id: 'quiz',
      title: 'Test Your Knowledge',
      description: 'Interactive quizzes and challenges',
      icon: <Trophy size={20} />
    }
  ];

  useEffect(() => {
    // Initialize session
    const storedSessionId = localStorage.getItem('educationSessionId');
    if (storedSessionId) {
      setSessionId(storedSessionId);
      loadProgress(storedSessionId);
    } else {
      const newSessionId = `edu-${Date.now()}`;
      localStorage.setItem('educationSessionId', newSessionId);
      setSessionId(newSessionId);
    }

    // Check if there's an artwork to analyze from navigation
    if (location.state?.artwork) {
      setCurrentArtwork(location.state.artwork);
      analyzeArtwork(location.state.artwork);
    } else {
      loadRandomArtwork();
    }

    scrollToBottom();
  }, [location]);

  useEffect(() => {
    scrollToBottom();
  }, [messages]);

  const scrollToBottom = () => {
    messagesEndRef.current?.scrollIntoView({ behavior: 'smooth' });
  };

  const loadProgress = async (sessionId) => {
    try {
      const response = await axios.get(`${API_BASE_URL}/api/education/progress/${sessionId}`);
      setProgress(response.data);
      setUserLevel(response.data.level || 'beginner');
    } catch (error) {
      console.log('No previous progress found');
    }
  };

  const loadRandomArtwork = async () => {
    try {
      const response = await axios.get(`${API_BASE_URL}/api/artworks/search`, {
        params: { limit: 1, random: true }
      });
      if (response.data.artworks && response.data.artworks.length > 0) {
        setCurrentArtwork(response.data.artworks[0]);
      }
    } catch (error) {
      console.error('Error loading artwork:', error);
    }
  };

  const analyzeArtwork = async (artwork) => {
    const analysisMessage = {
      id: Date.now(),
      isUser: false,
      text: `Let me analyze "${artwork.title}" by ${artwork.artist_name || 'Unknown Artist'}. This ${artwork.classification || 'artwork'} ${artwork.creation_date ? `from ${artwork.creation_date}` : ''} offers fascinating insights...`,
      timestamp: new Date()
    };
    
    setMessages(prev => [...prev, analysisMessage]);
    
    // Trigger AI analysis
    await sendMessage(`Analyze this artwork: ${artwork.title}`, 'analysis');
  };

  const sendMessage = async (text, moduleContext = currentModule) => {
    if (!text.trim() && !moduleContext) return;

    // Add user message
    if (text) {
      const userMessage = {
        id: Date.now(),
        isUser: true,
        text,
        timestamp: new Date()
      };
      setMessages(prev => [...prev, userMessage]);
    }

    setIsLoading(true);
    setInputValue('');

    try {
      // Build context for the AI
      const context = {
        module: moduleContext,
        userLevel,
        currentArtwork,
        sessionHistory: messages.slice(-5), // Last 5 messages for context
        progress
      };

      const response = await axios.post(`${API_BASE_URL}/api/education/chat`, {
        message: text,
        session_id: sessionId,
        context,
        module: moduleContext
      });

      const aiMessage = {
        id: Date.now() + 1,
        isUser: false,
        text: response.data.response,
        timestamp: new Date(),
        suggestions: response.data.suggestions,
        quiz: response.data.quiz
      };

      setMessages(prev => [...prev, aiMessage]);

      // Update progress
      setProgress(prev => ({
        ...prev,
        questionsAsked: prev.questionsAsked + 1,
        knowledgeScore: response.data.knowledgeScore || prev.knowledgeScore
      }));

      // Save progress
      await axios.post(`${API_BASE_URL}/api/education/progress`, {
        session_id: sessionId,
        progress: {
          ...progress,
          questionsAsked: progress.questionsAsked + 1
        }
      });

    } catch (error) {
      console.error('Error sending message:', error);
      
      const errorMessage = {
        id: Date.now() + 1,
        isUser: false,
        text: "I'm having trouble connecting right now. Please try again in a moment.",
        timestamp: new Date()
      };
      setMessages(prev => [...prev, errorMessage]);
    } finally {
      setIsLoading(false);
    }
  };

  const handleModuleClick = (moduleId) => {
    setCurrentModule(moduleId);
    
    const module = modules.find(m => m.id === moduleId);
    const introMessage = {
      id: Date.now(),
      isUser: false,
      text: `Let's explore ${module.title}! ${module.description}. What would you like to know?`,
      timestamp: new Date()
    };
    
    setMessages(prev => [...prev, introMessage]);
    
    // Load module-specific content
    sendMessage('', moduleId);
  };

  const handleQuickAction = (action) => {
    sendMessage(action);
  };

  const handleSubmit = (e) => {
    e.preventDefault();
    if (inputValue.trim()) {
      sendMessage(inputValue);
    }
  };

  const suggestedQuestions = [
    "What makes this artwork special?",
    "Explain the artistic technique used",
    "What was happening historically when this was created?",
    "How does this compare to other works from this period?",
    "What emotions does this artwork convey?"
  ];

  return (
    <Container>
      <Header>
        <Title>Art Education Studio</Title>
        <Subtitle>
          Your personal AI tutor for mastering art history and appreciation
        </Subtitle>
      </Header>

      <MainContent>
        <LeftPanel>
          <Card>
            <CardHeader>
              <IconWrapper>
                <BookOpen size={20} />
              </IconWrapper>
              <CardTitle>Learning Modules</CardTitle>
            </CardHeader>
            <LearningModules>
              {modules.map(module => (
                <ModuleCard
                  key={module.id}
                  active={currentModule === module.id}
                  onClick={() => handleModuleClick(module.id)}
                  whileHover={{ scale: 1.02 }}
                  whileTap={{ scale: 0.98 }}
                >
                  <div style={{ display: 'flex', alignItems: 'center', gap: '12px' }}>
                    {module.icon}
                    <div>
                      <ModuleTitle>{module.title}</ModuleTitle>
                      <ModuleDescription>{module.description}</ModuleDescription>
                    </div>
                  </div>
                </ModuleCard>
              ))}
            </LearningModules>
          </Card>

          <Card>
            <CardHeader>
              <IconWrapper gradient="linear-gradient(135deg, #f093fb 0%, #f5576c 100%)">
                <Trophy size={20} />
              </IconWrapper>
              <CardTitle>Your Progress</CardTitle>
            </CardHeader>
            <ProgressSection>
              <ProgressItem>
                <ProgressLabel>
                  <GraduationCap size={16} />
                  Knowledge Level
                </ProgressLabel>
                <ProgressValue>{userLevel}</ProgressValue>
              </ProgressItem>
              <ProgressBar>
                <ProgressFill progress={progress.knowledgeScore} />
              </ProgressBar>
              
              <ProgressItem>
                <ProgressLabel>
                  <MessageCircle size={16} />
                  Questions Asked
                </ProgressLabel>
                <ProgressValue>{progress.questionsAsked}</ProgressValue>
              </ProgressItem>
              
              <ProgressItem>
                <ProgressLabel>
                  <Eye size={16} />
                  Artworks Analyzed
                </ProgressLabel>
                <ProgressValue>{progress.artworksAnalyzed}</ProgressValue>
              </ProgressItem>
              
              <ProgressItem>
                <ProgressLabel>
                  <Award size={16} />
                  Lessons Completed
                </ProgressLabel>
                <ProgressValue>{progress.lessonsCompleted}</ProgressValue>
              </ProgressItem>
            </ProgressSection>
          </Card>
        </LeftPanel>

        <CenterPanel>
          <Card>
            <CardHeader>
              <IconWrapper>
                <Brain size={20} />
              </IconWrapper>
              <CardTitle>AI Art Tutor</CardTitle>
            </CardHeader>
            
            <ChatContainer>
              <ChatMessages>
                <AnimatePresence>
                  {messages.map((message) => (
                    <Message
                      key={message.id}
                      isUser={message.isUser}
                      initial={{ opacity: 0, y: 20 }}
                      animate={{ opacity: 1, y: 0 }}
                      exit={{ opacity: 0, y: -20 }}
                    >
                      <MessageAvatar isUser={message.isUser}>
                        {message.isUser ? <User size={20} /> : <Bot size={20} />}
                      </MessageAvatar>
                      <MessageContent isUser={message.isUser}>
                        <MessageText>{message.text}</MessageText>
                        {message.quiz && (
                          <QuickActions>
                            {message.quiz.options.map((option, idx) => (
                              <QuickActionButton
                                key={idx}
                                onClick={() => handleQuickAction(option)}
                              >
                                {option}
                              </QuickActionButton>
                            ))}
                          </QuickActions>
                        )}
                      </MessageContent>
                    </Message>
                  ))}
                </AnimatePresence>
                
                {isLoading && (
                  <Message isUser={false}>
                    <MessageAvatar>
                      <Bot size={20} />
                    </MessageAvatar>
                    <MessageContent>
                      <LoadingDots>
                        <span />
                        <span />
                        <span />
                      </LoadingDots>
                    </MessageContent>
                  </Message>
                )}
                <div ref={messagesEndRef} />
              </ChatMessages>
              
              <ChatInput onSubmit={handleSubmit}>
                <Input
                  type="text"
                  placeholder="Ask me anything about art..."
                  value={inputValue}
                  onChange={(e) => setInputValue(e.target.value)}
                  disabled={isLoading}
                />
                <SendButton type="submit" disabled={isLoading || !inputValue.trim()}>
                  <Send size={20} />
                  Send
                </SendButton>
              </ChatInput>
              
              <QuickActions>
                <QuickActionButton onClick={() => handleQuickAction("Explain this concept simply")}>
                  <Lightbulb size={14} /> Simplify
                </QuickActionButton>
                <QuickActionButton onClick={() => handleQuickAction("Give me an example")}>
                  <Eye size={14} /> Example
                </QuickActionButton>
                <QuickActionButton onClick={() => handleQuickAction("Test my understanding")}>
                  <HelpCircle size={14} /> Quiz Me
                </QuickActionButton>
                <QuickActionButton onClick={() => handleQuickAction("Go deeper")}>
                  <TrendingUp size={14} /> Advanced
                </QuickActionButton>
              </QuickActions>
            </ChatContainer>
          </Card>
        </CenterPanel>

        <RightPanel>
          {currentArtwork && (
            <Card>
              <CardHeader>
                <IconWrapper gradient="linear-gradient(135deg, #fa709a 0%, #fee140 100%)">
                  <Eye size={20} />
                </IconWrapper>
                <CardTitle>Current Artwork</CardTitle>
              </CardHeader>
              
              <ArtworkPreview>
                <ArtworkImage 
                  src={currentArtwork.image_url || currentArtwork.thumbnail_url || '/api/placeholder/300/400'}
                  alt={currentArtwork.title}
                  onClick={() => navigate(`/artwork/${currentArtwork.id}`, { 
                    state: { artwork: currentArtwork } 
                  })}
                />
                <ArtworkOverlay>
                  <ArtworkTitle>{currentArtwork.title}</ArtworkTitle>
                  <ArtworkArtist>
                    {currentArtwork.artist_name || 'Unknown Artist'}
                  </ArtworkArtist>
                </ArtworkOverlay>
              </ArtworkPreview>
            </Card>
          )}
          
          <Card>
            <CardHeader>
              <IconWrapper gradient="linear-gradient(135deg, #4facfe 0%, #00f2fe 100%)">
                <Sparkles size={20} />
              </IconWrapper>
              <CardTitle>Suggested Questions</CardTitle>
            </CardHeader>
            
            <SuggestedQuestions>
              {suggestedQuestions.map((question, idx) => (
                <SuggestedQuestion
                  key={idx}
                  onClick={() => {
                    setInputValue(question);
                    sendMessage(question);
                  }}
                >
                  {question}
                </SuggestedQuestion>
              ))}
            </SuggestedQuestions>
          </Card>
        </RightPanel>
      </MainContent>
    </Container>
  );
};

export default Education;
